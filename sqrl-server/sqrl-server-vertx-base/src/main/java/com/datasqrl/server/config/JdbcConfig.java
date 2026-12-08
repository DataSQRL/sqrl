/*
 * Copyright © 2021 DataSQRL (contact@datasqrl.com)
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.datasqrl.server.config;

import static com.google.common.base.Preconditions.checkNotNull;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.fasterxml.jackson.annotation.Nulls;
import java.util.List;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class JdbcConfig {

  private String url;

  public void validateConfig() {
    checkNotNull(url, "The 'url' config must be set");
  }

  @Getter
  @Setter
  @NoArgsConstructor
  public static class DuckDbConfig extends JdbcConfig {

    @JsonProperty("use-disk-cache")
    private boolean useDiskCache;

    @JsonProperty("use-version-guessing")
    private boolean useVersionGuessing;

    /** Creates an S3 secret from the AWS credential provider chain that DuckDB refreshes. */
    @JsonProperty("use-credential-chain")
    private boolean useCredentialChain;

    /** URL of an S3-compatible store such as S3Mock, for example {@code http://localhost:9090}. */
    @JsonProperty("s3-endpoint")
    private String s3Endpoint;

    @JsonProperty("memory-limit")
    private String memoryLimit;

    /**
     * Number of duplicated connections, so the number of queries DuckDB runs at once. 1 by default:
     * with more, concurrent queries fail when a {@code use-credential-chain} secret expires
     * (duckdb/duckdb-httpfs#462).
     */
    @JsonProperty("pool-size")
    private int poolSize = 1;

    /**
     * Directory DuckDB spills to; {@code null} means a {@code sqrl-duckdb} dir in java.io.tmpdir.
     */
    @JsonProperty("temp-directory")
    private String tempDirectory;

    @JsonProperty("max-temp-directory-size")
    private String maxTempDirectorySize = "4GB";

    /**
     * How long DuckDB reuses the table metadata it got from an attached catalog, as a DuckDB
     * interval such as {@code 5 seconds}. {@code null} asks the catalog on every query.
     */
    @JsonProperty("max-table-staleness")
    private String maxTableStaleness;

    /**
     * Iceberg catalogs to attach at startup. The compiler writes this list from the Iceberg
     * connector; it is not a key of the package file.
     */
    @JsonProperty("iceberg-catalogs")
    @JsonSetter(nulls = Nulls.AS_EMPTY)
    private List<IcebergCatalogConfig> icebergCatalogs = List.of();
  }

  /**
   * An Iceberg catalog that DuckDB reads tables through as {@code <alias>.<database>.<table>}. The
   * compiler builds it from the Iceberg connector and writes it without its unset fields.
   */
  @Getter
  @Setter
  @NoArgsConstructor
  @JsonIgnoreProperties(ignoreUnknown = true)
  @JsonInclude(JsonInclude.Include.NON_NULL)
  public static class IcebergCatalogConfig {

    public static final String TYPE_GLUE = "glue";
    public static final String TYPE_REST = "rest";

    /** Name the catalog is attached under. */
    private String alias;

    /** {@link #TYPE_GLUE} or {@link #TYPE_REST}. */
    private String type;

    /** Glue: the AWS account id of the catalog, or {@code :} for the account of the caller. */
    private String account;

    /** Glue: region of the catalog; {@code null} takes the region of the AWS environment. */
    private String region;

    /** REST: URL of the catalog. */
    private String uri;

    /** REST: warehouse the catalog is asked for; may be {@code null}. */
    private String warehouse;
  }
}
