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

import java.io.{File, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.security.PrivilegedExceptionAction
import java.util.{Collections, List => JList}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.JavaConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.CommonConfigurationKeysPublic.HADOOP_SECURITY_AUTHENTICATION
import org.apache.hadoop.io.Text
import org.apache.hadoop.minikdc.MiniKdc
import org.apache.hadoop.security.{Credentials, UserGroupInformation}
import org.apache.hadoop.security.alias.{CredentialProvider, CredentialProviderFactory}
import org.apache.hadoop.security.alias.CredentialProvider.CredentialEntry
import org.apache.hadoop.security.token.{DelegationTokenIssuer, Token, TokenIdentifier}
import org.apache.hadoop.security.token.TokenRenewer
import org.apache.hadoop.security.token.delegation.AbstractDelegationTokenIdentifier
import org.apache.hadoop.yarn.conf.YarnConfiguration

import org.apache.spark.{SparkConf, SparkFunSuite}
import org.apache.spark.deploy.SparkHadoopUtil
import org.apache.spark.internal.config._
import org.apache.spark.util.Utils

private class TokenIssuingCredentialProvider(uri: URI, conf: Configuration, service: String)
  extends CredentialProvider with DelegationTokenIssuer {

  override def getCanonicalServiceName(): String = service

  override def getDelegationToken(renewer: String): Token[_ <: TokenIdentifier] = {
    val user = UserGroupInformation.getCurrentUser()
    TokenIssuingCredentialProvider.callers.add(user)
    TokenIssuingCredentialProvider.requested.add(uri.toString)
    TokenIssuingCredentialProvider.confs.add(conf)
    uri.getAuthority match {
      case "unreachable" => throw new IOException(s"Connection refused: $uri")
      case "linkage" => throw TokenIssuingCredentialProvider.missingApi()
      case _ =>
    }
    val id = new TestDelegationTokenIdentifier(new Text(user.getUserName))
    id.setIssueDate(TokenIssuingCredentialProvider.ISSUE_DATE)
    new Token[TokenIdentifier](id.getBytes, renewer.getBytes(UTF_8),
      TokenIssuingCredentialProvider.KIND, new Text(getCanonicalServiceName()))
  }

  override def flush(): Unit = {}

  override def getCredentialEntry(alias: String): CredentialEntry = null

  override def getAliases(): JList[String] = Collections.emptyList()

  override def createCredentialEntry(name: String, credential: Array[Char]): CredentialEntry =
    throw new UnsupportedOperationException()

  override def deleteCredentialEntry(name: String): Unit =
    throw new UnsupportedOperationException()
}

private object TokenIssuingCredentialProvider {
  val KIND = new Text("SPARK_TEST_CREDENTIAL_PROVIDER_TOKEN")
  val ISSUE_DATE = 1000000L
  val RENEW_INTERVAL = 86400000L
  val callers = new ConcurrentLinkedQueue[UserGroupInformation]()
  val requested = new ConcurrentLinkedQueue[String]()
  val confs = new ConcurrentLinkedQueue[Configuration]()
  val renewed = new ConcurrentLinkedQueue[String]()
  val cancelled = new ConcurrentLinkedQueue[String]()
  var renewalRefusedFor: String = null

  def missingApi(): NoSuchMethodError = new NoSuchMethodError("addDelegationTokens")

  def reset(): Unit = {
    callers.clear()
    requested.clear()
    confs.clear()
    renewed.clear()
    cancelled.clear()
    renewalRefusedFor = null
  }
}

private class TokenIssuingCredentialProviderFactory extends CredentialProviderFactory {
  override def createProvider(uri: URI, conf: Configuration): CredentialProvider = {
    uri.getScheme match {
      case "dtissuer" => new TokenIssuingCredentialProvider(uri, conf, uri.toString)
      case "dtstore" =>
        new TokenIssuingCredentialProvider(uri, conf, s"${uri.getScheme}://${uri.getRawAuthority}")
      case _ => null
    }
  }
}

private class TestDelegationTokenIdentifier(owner: Text)
  extends AbstractDelegationTokenIdentifier(owner, null, null) {

  def this() = this(new Text())

  override def getKind: Text = TokenIssuingCredentialProvider.KIND
}

private class TestDelegationTokenRenewer extends TokenRenewer {
  override def handleKind(kind: Text): Boolean = kind == TokenIssuingCredentialProvider.KIND

  override def isManaged(token: Token[_]): Boolean = true

  override def renew(token: Token[_], conf: Configuration): Long = {
    TokenIssuingCredentialProvider.renewed.add(token.getService.toString)
    if (token.getService.toString == TokenIssuingCredentialProvider.renewalRefusedFor) {
      throw new IOException(s"Renewal refused for $token")
    }
    TokenIssuingCredentialProvider.ISSUE_DATE + TokenIssuingCredentialProvider.RENEW_INTERVAL
  }

  override def cancel(token: Token[_], conf: Configuration): Unit = {
    TokenIssuingCredentialProvider.cancelled.add(token.getService.toString)
  }
}

class CredentialProvidersDelegationTokenProviderSuite extends SparkFunSuite {

  private val rmPrincipal = "rm/rm.example.com@EXAMPLE.COM"

  override def beforeEach(): Unit = {
    super.beforeEach()
    TokenIssuingCredentialProvider.reset()
  }

  private def hadoopConf(providerPath: String): Configuration = {
    val conf = new Configuration(false)
    conf.set(CredentialProviderFactory.CREDENTIAL_PROVIDER_PATH, providerPath)
    conf.set(YarnConfiguration.RM_PRINCIPAL, rmPrincipal)
    conf
  }

  private def yarnConf(): SparkConf = new SparkConf(false).setMaster("yarn")

  private def obtain(hadoopConf: Configuration, sparkConf: SparkConf): Credentials = {
    val creds = new Credentials()
    val nextRenewal = new CredentialProvidersDelegationTokenProvider()
      .obtainDelegationTokens(hadoopConf, sparkConf, creds)
    assert(nextRenewal === None)
    creds
  }

  private def renewerOf(creds: Credentials, service: String): String = {
    val token = creds.getToken(new Text(service))
    assert(token !== null, s"No token for $service")
    new String(token.getPassword, UTF_8)
  }

  test("tokens are not required without Kerberos") {
    val provider = new CredentialProvidersDelegationTokenProvider()
    assert(!provider.delegationTokensRequired(yarnConf(), hadoopConf("dtissuer://vault-a/")))
  }

  test("obtain tokens from the credential providers that issue them") {
    val creds = obtain(hadoopConf("user:///,dtissuer://vault-a/"), yarnConf())
    assert(renewerOf(creds, "dtissuer://vault-a/") === rmPrincipal)
    assert(creds.numberOfTokens() === 1)
  }

  test("use the current user as renewer outside YARN") {
    val creds = obtain(hadoopConf("dtissuer://vault-a/"), new SparkConf(false).setMaster("local"))
    assert(renewerOf(creds, "dtissuer://vault-a/") ===
      UserGroupInformation.getCurrentUser().getUserName())
  }

  test("obtain tokens with no renewer from excluded credential providers") {
    val sparkConf = yarnConf().set(YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE,
      Seq("dtissuer://vault-b/", "VAULT-C", "https@vault-d:8200", "vault-e:8200", "vault_f"))
    val paths = Seq("vault-a", "vault-b", "vault-c", "vault-d", "vault-e", "vault_f")
      .map(host => s"dtissuer://$host/")
    val creds = obtain(hadoopConf(paths.mkString(", ")), sparkConf)
    assert(renewerOf(creds, "dtissuer://vault-a/") === rmPrincipal)
    paths.tail.foreach { path =>
      assert(renewerOf(creds, path) === "", path)
    }
  }

  test("warn about excluded hosts that name no credential provider") {
    val sparkConf = yarnConf().set(YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE,
      Seq("vault-a", "vault-x"))
    val appender = new LogAppender("an exclusion that matches nothing")
    withLogAppender(appender) {
      obtain(hadoopConf("dtissuer://vault-a/"), sparkConf)
    }
    val warnings = appender.loggingEvents.map(_.getMessage.getFormattedMessage)
      .filter(_.contains(YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE.key))
    assert(warnings.exists(_.contains("vault-x")), warnings)
    assert(!warnings.exists(_.contains("vault-a")), warnings)
  }

  test("skip renewable credential providers when YARN has no principal to renew with") {
    val conf = hadoopConf("dtissuer://vault-a/,dtissuer://vault-b/")
    conf.unset(YarnConfiguration.RM_PRINCIPAL)
    val sparkConf = yarnConf().set(YARN_KERBEROS_CREDENTIAL_PROVIDER_RENEWAL_EXCLUDE,
      Seq("vault-b"))
    val creds = obtain(conf, sparkConf)
    assert(creds.getToken(new Text("dtissuer://vault-a/")) === null)
    assert(renewerOf(creds, "dtissuer://vault-b/") === "")
    assert(creds.numberOfTokens() === 1)
  }

  test("an unreachable credential provider does not prevent tokens of the others") {
    val creds = obtain(hadoopConf("dtissuer://unreachable/,dtissuer://vault-a/"), yarnConf())
    assert(TokenIssuingCredentialProvider.callers.size() === 2)
    assert(renewerOf(creds, "dtissuer://vault-a/") === rmPrincipal)
    assert(creds.numberOfTokens() === 1)
  }

  test("obtain a token from every token service of a credential store") {
    val creds = obtain(hadoopConf("dtissuer://vault-a/a,dtissuer://vault-a/b"), yarnConf())
    assert(renewerOf(creds, "dtissuer://vault-a/a") === rmPrincipal)
    assert(renewerOf(creds, "dtissuer://vault-a/b") === rmPrincipal)
    assert(creds.numberOfTokens() === 2)
  }

  test("ask each token service once, without retries") {
    val creds = obtain(
      hadoopConf("dtstore://unreachable/a,dtstore://unreachable/b,dtstore://vault-a/a," +
        "dtstore://vault-a/b"),
      yarnConf())
    assert(TokenIssuingCredentialProvider.callers.size() === 2)
    assert(renewerOf(creds, "dtstore://vault-a") === rmPrincipal)
    assert(creds.numberOfTokens() === 1)
    TokenIssuingCredentialProvider.confs.asScala.foreach { conf =>
      assert(conf.get("hadoop.security.credential.vault.retry.count") === "0")
    }
  }

  test("a credential provider with a missing Hadoop API does not prevent tokens of the others") {
    val creds = obtain(
      hadoopConf("dtissuer://vault-a/,dtissuer://linkage/,dtissuer://vault-b/"), yarnConf())
    assert(renewerOf(creds, "dtissuer://vault-a/") === rmPrincipal)
    assert(renewerOf(creds, "dtissuer://vault-b/") === rmPrincipal)
    assert(creds.numberOfTokens() === 2)
  }

  test("report when to obtain new tokens if Spark renews them with a keytab") {
    val provider = new CredentialProvidersDelegationTokenProvider()
    val conf = hadoopConf("dtissuer://vault-a/")
    val sparkConf = yarnConf().set(PRINCIPAL, "spark@EXAMPLE.COM")
    val expected = TokenIssuingCredentialProvider.ISSUE_DATE +
      TokenIssuingCredentialProvider.RENEW_INTERVAL

    assert(provider.obtainDelegationTokens(conf, sparkConf, new Credentials()) ===
      Some(expected))
    assert(TokenIssuingCredentialProvider.renewed.asScala.toSeq === Seq("dtissuer://vault-a/"))
    assert(TokenIssuingCredentialProvider.cancelled.asScala.toSeq === Seq("dtissuer://vault-a/"))
    assert(TokenIssuingCredentialProvider.callers.size() === 2)

    assert(provider.obtainDelegationTokens(conf, sparkConf, new Credentials()) ===
      Some(expected))
    assert(TokenIssuingCredentialProvider.callers.size() === 3)
  }

  test("learn the renewal interval from the credential providers that issued tokens only") {
    val creds = new Credentials()
    val nextRenewal = new CredentialProvidersDelegationTokenProvider().obtainDelegationTokens(
      hadoopConf("dtissuer://unreachable/,dtissuer://vault-a/"),
      yarnConf().set(PRINCIPAL, "spark@EXAMPLE.COM"), creds)
    assert(nextRenewal === Some(TokenIssuingCredentialProvider.ISSUE_DATE +
      TokenIssuingCredentialProvider.RENEW_INTERVAL))
    assert(TokenIssuingCredentialProvider.requested.asScala.toSeq ===
      Seq("dtissuer://unreachable/", "dtissuer://vault-a/", "dtissuer://vault-a/"))
    assert(renewerOf(creds, "dtissuer://vault-a/") === rmPrincipal)
  }

  test("obtain new tokens after a fixed interval until the renewal interval is known") {
    val provider = new CredentialProvidersDelegationTokenProvider()
    val conf = hadoopConf("dtissuer://vault-a/")
    val sparkConf = yarnConf().set(PRINCIPAL, "spark@EXAMPLE.COM")
    val issueDate = TokenIssuingCredentialProvider.ISSUE_DATE

    TokenIssuingCredentialProvider.renewalRefusedFor = "dtissuer://vault-a/"
    try {
      assert(provider.obtainDelegationTokens(conf, sparkConf, new Credentials()) ===
        Some(issueDate + CredentialProvidersDelegationTokenProvider.UNKNOWN_RENEWAL_INTERVAL))
      assert(TokenIssuingCredentialProvider.cancelled.asScala.toSeq === Seq("dtissuer://vault-a/"))
    } finally {
      TokenIssuingCredentialProvider.renewalRefusedFor = null
    }

    assert(provider.obtainDelegationTokens(conf, sparkConf, new Credentials()) ===
      Some(issueDate + TokenIssuingCredentialProvider.RENEW_INTERVAL))
  }

  test("a proxy user obtains tokens as itself through the Kerberos login of its real user") {
    SparkHadoopUtil.get

    var kdc: MiniKdc = null
    try {
      val kdcDir = Utils.createTempDir()
      kdc = new MiniKdc(MiniKdc.createConf(), kdcDir)
      kdc.start()
      val keytab = new File(kdcDir, "service.keytab")
      kdc.createPrincipal(keytab, "service")

      val krbConf = hadoopConf("dtissuer://vault-a/")
      krbConf.set(HADOOP_SECURITY_AUTHENTICATION, "kerberos")
      UserGroupInformation.setConfiguration(krbConf)

      val provider = new CredentialProvidersDelegationTokenProvider()
      assert(provider.delegationTokensRequired(new SparkConf(false), krbConf))
      assert(!provider.delegationTokensRequired(new SparkConf(false), new Configuration(false)))
      assert(!provider.delegationTokensRequired(new SparkConf(false),
        hadoopConf("jceks://file/tmp/creds.jceks,localjceks://file/tmp/local.jceks,user:///")))

      val realUser = UserGroupInformation.loginUserFromKeytabAndReturnUGI(
        s"service@${kdc.getRealm}", keytab.getAbsolutePath)
      val proxyUser = UserGroupInformation.createProxyUser("alice", realUser)
      val manager = new HadoopDelegationTokenManager(new SparkConf(false), krbConf, null)
      val creds = new Credentials()
      proxyUser.doAs(new PrivilegedExceptionAction[Unit] {
        override def run(): Unit = manager.obtainDelegationTokens(creds)
      })

      assert(TokenIssuingCredentialProvider.callers.asScala.toSeq === Seq(proxyUser))
      assert(renewerOf(creds, "dtissuer://vault-a/") === "alice")
    } finally {
      if (kdc != null) {
        kdc.stop()
      }
      UserGroupInformation.reset()
    }
  }
}
