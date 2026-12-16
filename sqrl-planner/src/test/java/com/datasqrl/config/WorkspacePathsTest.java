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
package com.datasqrl.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCollector;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class WorkspacePathsTest {

  @TempDir Path tempDir;

  /** A work directory next to the project, as a language server uses. */
  private Path workDir;

  private Path projectDir;

  @BeforeEach
  void setUp() throws IOException {
    workDir = Files.createDirectories(tempDir.resolve("work"));
    projectDir = Files.createDirectories(tempDir.resolve("project"));
  }

  @Test
  void givenBoundaryContainingProjectOutsideWorkspace_whenResolve_thenResolvesInTheProject() {
    var paths = workspacePaths(tempDir);

    assertThat(paths.projectPaths().resolve("script.main", "main.sqrl", ErrorCollector.root()))
        .isEqualTo(projectDir.resolve("main.sqrl"));
    assertThat(
            paths
                .projectPaths()
                .resolve(
                    "script.include.lib.package", "../lib/package.json", ErrorCollector.root()))
        .isEqualTo(tempDir.resolve("lib/package.json"));
  }

  @Test
  void givenBoundary_whenResolvePathLeavingIt_thenFailsNamingKeyAndValue() {
    var paths = workspacePaths(projectDir);

    assertThatThrownBy(
            () ->
                paths
                    .projectPaths()
                    .resolve("script.main", "../work/main.sqrl", ErrorCollector.root()))
        .isInstanceOf(CollectedException.class)
        .hasMessage(
            "Value [../work/main.sqrl] for key [script.main] is not valid. " + ProjectPaths.RULE);
  }

  @Test
  void givenNoBoundary_whenResolvePathOfProjectOutsideWorkspace_thenFailsNamingKeyAndValue() {
    var paths =
        new WorkspacePaths(
            workDir, workDir.resolve("build"), workDir.resolve("deploy"), projectDir);

    assertThat(paths.pathsBoundary()).isEqualTo(workDir);
    assertThatThrownBy(
            () -> paths.projectPaths().resolve("script.main", "main.sqrl", ErrorCollector.root()))
        .isInstanceOf(CollectedException.class)
        .hasMessage("Value [main.sqrl] for key [script.main] is not valid. " + ProjectPaths.RULE);
  }

  private WorkspacePaths workspacePaths(Path pathsBoundary) {
    return new WorkspacePaths(
        workDir, workDir.resolve("build"), workDir.resolve("deploy"), projectDir, pathsBoundary);
  }
}
