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

package org.apache.spark.sql.connect.service

import java.io.FileInputStream
import java.security.KeyStore
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.net.ssl.{KeyManagerFactory, TrustManagerFactory}

import io.grpc.{ManagedChannel, Status, StatusRuntimeException}
import io.grpc.netty.{GrpcSslContexts, NettyChannelBuilder}

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkFunSuite}
import org.apache.spark.connect.proto
import org.apache.spark.sql.connect.config.Connect.CONNECT_GRPC_BINDING_PORT
import org.apache.spark.util.Utils

class SparkConnectServiceTlsSuite extends SparkFunSuite with LocalSparkContext {

  private val password = "password".toCharArray

  private lazy val keyStore: KeyStore = {
    val keyStore = KeyStore.getInstance("JKS")
    val file = copyAndGetResourceFile("keystore", ".jks")
    Utils.tryWithResource(new FileInputStream(file))(keyStore.load(_, password))
    keyStore
  }

  private def keyManagerFactory: KeyManagerFactory = {
    val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    factory.init(keyStore, password)
    factory
  }

  // Trusts only the certificate of the test key store.
  private def trustManagerFactory: TrustManagerFactory = {
    val factory = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm)
    factory.init(keyStore)
    factory
  }

  // Releases a session that does not exist, which needs no SparkSession.
  private def releaseSession(channel: ManagedChannel): Unit = {
    try {
      val request = proto.ReleaseSessionRequest
        .newBuilder()
        .setUserContext(proto.UserContext.newBuilder().setUserId("tls-user"))
        .setSessionId(UUID.randomUUID().toString)
        .build()
      val response = proto.SparkConnectServiceGrpc
        .newBlockingStub(channel)
        .withDeadlineAfter(1, TimeUnit.MINUTES)
        .releaseSession(request)
      assert(response.getSessionId === request.getSessionId)
    } finally {
      channel.shutdownNow()
    }
  }

  test("startWithTls serves TLS clients only") {
    sc = new SparkContext(
      new SparkConf()
        .setMaster("local[1]")
        .setAppName(getClass.getName)
        .set(CONNECT_GRPC_BINDING_PORT.key, "0"))
    SparkConnectService.startWithTls(sc, keyManagerFactory)
    try {
      // The certificate is issued for the name "Unknown".
      val builder = NettyChannelBuilder
        .forAddress("localhost", SparkConnectService.localPort)
        .overrideAuthority("Unknown")
      val clientContext = GrpcSslContexts
        .forClient()
        .trustManager(trustManagerFactory)
        .build()
      releaseSession(builder.sslContext(clientContext).build())

      val e = intercept[StatusRuntimeException] {
        releaseSession(builder.usePlaintext().build())
      }
      assert(e.getStatus.getCode === Status.Code.UNAVAILABLE)

      // It must not be taken for the running service, which may serve plaintext.
      intercept[IllegalStateException] {
        SparkConnectService.startWithTls(sc, keyManagerFactory)
      }
    } finally {
      SparkConnectService.stop()
    }
  }
}
