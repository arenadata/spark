/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.spark.deploy.security

import java.net.URI
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.security.{Credentials, UserGroupInformation}
import org.apache.hadoop.security.alias.CredentialProviderFactory
import org.apache.hadoop.security.token.Token
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenIdentifier

import org.apache.spark.SparkConf
import org.apache.spark.internal.Logging
import org.apache.spark.internal.config._
import org.apache.spark.security.HadoopDelegationTokenProvider
import org.apache.spark.util.Utils

private[deploy] class CredentialProvidersDelegationTokenProvider
    extends HadoopDelegationTokenProvider with Logging {

  import CredentialProvidersDelegationTokenProvider._

  private var tokenRenewalInterval: Option[Long] = null

  override val serviceName: String = "credentialproviders"

  override def delegationTokensRequired(
      sparkConf: SparkConf,
      hadoopConf: Configuration): Boolean = {
    UserGroupInformation.isSecurityEnabled && providerPaths(hadoopConf).nonEmpty
  }

  override def obtainDelegationTokens(
      hadoopConf: Configuration,
      sparkConf: SparkConf,
      creds: Credentials): Option[Long] = {
    try {
      val paths = providerPaths(hadoopConf)
      val excludedHosts = sparkConf.get(YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE)
        .flatMap(entryHost)
        .toSet
      val unmatched = excludedHosts -- paths.flatMap(providerHost)
      if (unmatched.nonEmpty) {
        logWarning(s"${YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE.key} names hosts " +
          s"${unmatched.mkString(", ")} of no credential provider in " +
          s"${CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH}.")
      }
      val (excluded, renewable) =
        paths.partition(path => providerHost(path).exists(excludedHosts.contains))
      val obtained = new Credentials()
      issueTokens(hadoopConf, excluded, "", obtained)
      if (renewable.nonEmpty) {
        HadoopFSDelegationTokenProvider.tokenRenewer(sparkConf, hadoopConf) match {
          case Some(renewer) => issueTokens(hadoopConf, renewable, renewer, obtained)
          case None =>
            logWarning("Not obtaining delegation tokens from credential providers " +
              s"${renewable.mkString(", ")}: there is no YARN Resource Manager principal to use " +
              "as renewer.")
        }
      }
      obtained.getAllTokens.asScala.foreach { token =>
        logInfo(s"Got delegation token for ${token.getService}: $token")
      }
      creds.addAll(obtained)
      nextRenewalDate(hadoopConf, sparkConf, paths, obtained)
    } catch {
      case e @ (NonFatal(_) | _: LinkageError) =>
        logWarning(Utils.createFailedToGetTokenMessage(serviceName, e))
        None
    }
  }

  private def issueTokens(
      hadoopConf: Configuration,
      paths: Seq[String],
      renewer: String,
      creds: Credentials): Unit = {
    if (paths.nonEmpty) {
      val conf = new Configuration(hadoopConf)
      conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, paths.mkString(","))
      conf.setInt(VAULT_RETRY_COUNT, 0)
      CredentialProviderFactory.addDelegationTokens(conf, renewer, creds)
    }
  }

  private def nextRenewalDate(
      hadoopConf: Configuration,
      sparkConf: SparkConf,
      paths: Seq[String],
      obtained: Credentials): Option[Long] = {
    val issueDates = obtained.getAllTokens.asScala.flatMap(issueDate)
    if (issueDates.isEmpty || !renewsTokens(sparkConf)) {
      None
    } else {
      if (tokenRenewalInterval == null) {
        tokenRenewalInterval = renewalInterval(hadoopConf, paths)
      }
      tokenRenewalInterval.map(issueDates.min + _)
    }
  }

  private def renewsTokens(sparkConf: SparkConf): Boolean = {
    sparkConf.contains(PRINCIPAL) || sparkConf.get(KERBEROS_RENEWAL_CREDENTIALS) == "ccache"
  }

  private def renewalInterval(hadoopConf: Configuration, paths: Seq[String]): Option[Long] = {
    val probe = new Credentials()
    issueTokens(hadoopConf, paths, UserGroupInformation.getCurrentUser().getUserName(), probe)
    val intervals = probe.getAllTokens.asScala.flatMap { token =>
      try {
        issueDate(token).map(token.renew(hadoopConf) - _)
      } catch {
        case NonFatal(e) =>
          logDebug(s"Cannot renew $token to learn its renewal interval.", e)
          None
      } finally {
        Utils.tryLogNonFatalError(token.cancel(hadoopConf))
      }
    }
    if (intervals.isEmpty) None else Some(intervals.min)
  }

  private def issueDate(token: Token[_]): Option[Long] = {
    Try(token.decodeIdentifier()).toOption.collect {
      case id: AbstractDelegationTokenIdentifier if id.getIssueDate > 0 => id.getIssueDate
    }
  }

  private def providerPaths(hadoopConf: Configuration): Seq[String] = {
    val servers = mutable.HashSet[String]()
    hadoopConf.getTrimmedStringCollection(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH)
      .asScala.toList
      .filterNot(path => uri(path).flatMap(u => Option(u.getScheme)).exists(KEYSTORE_SCHEMES))
      .filter(path => servers.add(server(path)))
  }

  private def server(path: String): String = {
    uri(path).map(u => s"${u.getScheme}://${u.getRawAuthority}").getOrElse(path)
  }

  private def providerHost(path: String): Option[String] = {
    uri(path).flatMap(u => Option(u.getRawAuthority)).flatMap(host)
  }

  private def entryHost(entry: String): Option[String] = {
    host(uri(entry).flatMap(u => Option(u.getRawAuthority)).getOrElse(entry.takeWhile(_ != '/')))
  }

  private def host(authority: String): Option[String] = {
    val hostPort = authority.substring(authority.lastIndexOf('@') + 1)
    val host = if (hostPort.startsWith("[")) {
      hostPort.substring(0, hostPort.indexOf(']') + 1)
    } else {
      hostPort.takeWhile(_ != ':')
    }
    Some(host.toLowerCase(Locale.ROOT)).filter(_.nonEmpty)
  }

  private def uri(path: String): Option[URI] = Try(new URI(path)).toOption
}

private object CredentialProvidersDelegationTokenProvider {
  private val KEYSTORE_SCHEMES = Set("jceks", "localjceks", "bcfks", "localbcfks", "user")
  private val VAULT_RETRY_COUNT = "hadoop.security.credential.vault.retry.count"
}
