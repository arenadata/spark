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

package org.apache.spark.sql.execution.command.v1

import org.mockito.Mockito.{spy, verify, when}

import org.apache.spark.sql.classic.SparkSession
import org.apache.spark.sql.execution.command
import org.apache.spark.sql.internal.{SharedState, SQLConf}

/**
 * This base suite contains unified tests for the `DROP TABLE` command that check V1
 * table catalogs. The tests that cannot run for all V1 catalogs are located in more
 * specific test suites:
 *
 *   - V1 In-Memory catalog: `org.apache.spark.sql.execution.command.v1.DropTableSuite`
 *   - V1 Hive External catalog: `org.apache.spark.sql.hive.execution.command.DropTableSuite`
 */
trait DropTableSuiteBase extends command.DropTableSuiteBase {
  test("purge option") {
    withNamespace(s"$catalog.ns") {
      sql(s"CREATE NAMESPACE $catalog.ns")

      createTable(s"$catalog.ns.tbl")
      checkTables("ns", "tbl")

      sql(s"DROP TABLE $catalog.ns.tbl PURGE")
      checkTables("ns") // no tables
    }
  }
}

/**
 * The class contains tests for the `DROP TABLE` command to check V1 In-Memory table catalog.
 */
class DropTableSuite extends DropTableSuiteBase with CommandSuiteBase {

  test("external.table.purge does not imply PURGE for V1 table or partition drops") {
    // The in-memory catalog ignores purge, so check the flag passed to the external catalog.
    val external = spy(spark.sharedState.externalCatalog)
    val state = spy(spark.sharedState)
    when(state.externalCatalog).thenReturn(external)
    val session = new SparkSession(spark.sparkContext) {
      override lazy val sharedState: SharedState = state
    }
    session.conf.set(SQLConf.LEGACY_USE_V1_COMMAND.key, "true")
    Seq(false, true).foreach { purge =>
      val clause = if (purge) " PURGE" else ""
      val table = s"external_purge_$purge"
      withTempDir { dir =>
        withTable(table) {
          session.sql(
            s"""CREATE TABLE $table (v INT, p INT) USING parquet PARTITIONED BY (p)
               |LOCATION '${dir.toURI}' TBLPROPERTIES ('external.table.purge'='true')
               |""".stripMargin)
          session.sql(s"ALTER TABLE $table ADD PARTITION (p=1)")
          session.sql(s"ALTER TABLE $table DROP PARTITION (p=1)$clause")
          verify(external).dropPartitions(
            "default", table, Seq(Map("p" -> "1")), false, purge, false)
          session.sql(s"DROP TABLE $table$clause")
          verify(external).dropTable("default", table, false, purge)
        }
      }
    }
  }
}
