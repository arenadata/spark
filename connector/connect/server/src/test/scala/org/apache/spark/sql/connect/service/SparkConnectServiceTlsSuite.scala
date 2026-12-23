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

import java.io.{FileInputStream, IOException}
import java.net.ServerSocket
import java.security.KeyStore
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.net.ssl.KeyManagerFactory

import io.grpc.{ManagedChannel, Status, StatusRuntimeException}
import io.grpc.netty.{GrpcSslContexts, NettyChannelBuilder}
import io.netty.handler.ssl.util.InsecureTrustManagerFactory

import org.apache.spark.{LocalSparkContext, SparkConf, SparkContext, SparkFunSuite}
import org.apache.spark.connect.proto
import org.apache.spark.sql.connect.config.Connect.CONNECT_GRPC_BINDING_PORT
import org.apache.spark.util.Utils

class SparkConnectServiceTlsSuite extends SparkFunSuite with LocalSparkContext {

  private def keyManagerFactory: KeyManagerFactory = {
    val password = "password".toCharArray
    val keyStore = KeyStore.getInstance("JKS")
    val file = copyAndGetResourceFile("keystore", ".jks")
    Utils.tryWithResource(new FileInputStream(file))(keyStore.load(_, password))
    val factory = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm)
    factory.init(keyStore, password)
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

  private def newSparkContext(port: Int = 0): SparkContext =
    new SparkContext(
      new SparkConf()
        .setMaster("local[1]")
        .setAppName(getClass.getName)
        .set(CONNECT_GRPC_BINDING_PORT.key, port.toString))

  test("startWithTls serves TLS clients only") {
    sc = newSparkContext()
    SparkConnectService.startWithTls(sc, keyManagerFactory)
    try {
      val builder = NettyChannelBuilder.forAddress("localhost", SparkConnectService.localPort)
      val trustAll = GrpcSslContexts
        .forClient()
        .trustManager(InsecureTrustManagerFactory.INSTANCE)
        .build()
      releaseSession(builder.sslContext(trustAll).build())

      val e = intercept[StatusRuntimeException] {
        releaseSession(builder.usePlaintext().build())
      }
      assert(e.getStatus.getCode === Status.Code.UNAVAILABLE)
    } finally {
      SparkConnectService.stop()
    }
  }

  test("a running service rejects a second start and can still be stopped") {
    sc = newSparkContext()
    SparkConnectService.start(sc)
    val server = SparkConnectService.server
    try {
      val e = intercept[IllegalStateException] {
        SparkConnectService.startWithTls(sc, keyManagerFactory)
      }
      assert(e.getMessage.contains("already started"))
      SparkConnectService.start(sc)
      assert(SparkConnectService.server eq server)
      releaseSession(
        NettyChannelBuilder.forAddress("localhost", server.getPort).usePlaintext().build())
    } finally {
      SparkConnectService.stop()
    }
    assert(server.isShutdown)

    SparkConnectService.startWithTls(sc, keyManagerFactory)
    try assert(SparkConnectService.server ne server)
    finally SparkConnectService.stop()
  }

  test("a start that cannot bind its port does not replace the server") {
    Utils.tryWithResource(new ServerSocket(0)) { occupied =>
      sc = newSparkContext(occupied.getLocalPort)
      val server = SparkConnectService.server
      intercept[IOException](SparkConnectService.startWithTls(sc, keyManagerFactory))
      assert(SparkConnectService.server eq server)
    }
  }
}
