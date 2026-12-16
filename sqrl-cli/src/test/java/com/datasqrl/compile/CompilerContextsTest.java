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
package com.datasqrl.compile;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.datasqrl.compile.CompilerContexts.Directories;
import com.datasqrl.config.SqrlConstants;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.error.CollectedException;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.packager.Packager;
import com.datasqrl.plan.validate.ExecutionGoal;
import com.datasqrl.util.ConfigLoaderUtils;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;

/**
 * Tests a compilation in a work directory outside the project, as a tool such as a language server
 * runs it so that it does not write into the project.
 */
class CompilerContextsTest {

  private static final String PACKAGE =
      """
      {
        "version": "1",
        "enabled-engines": ["vertx", "postgres", "kafka", "flink"],
        "script": {"main": "main.sqrl"}
      }
      """;

  private static final String MAIN =
      """
      CREATE TABLE Events (id INT NOT NULL) WITH ('connector' = 'datagen');
      """;

  @TempDir Path tempDir;

  private Path projectDir;
  private Path workDir;
  private Path buildDir;
  private final ErrorCollector errors = ErrorCollector.root();

  @BeforeEach
  void setUp() throws IOException {
    projectDir = Files.createDirectories(tempDir.resolve("project"));
    workDir = Files.createDirectories(tempDir.resolve("work"));
    buildDir = workDir.resolve(SqrlConstants.BUILD_DIR_NAME);
    Files.writeString(projectDir.resolve("package.json"), PACKAGE);
    Files.writeString(projectDir.resolve("main.sqrl"), MAIN);
  }

  @Test
  void givenWorkDirOutsideProjectAndBoundaryAboveBoth_whenPreprocess_thenBuildsTheProject() {
    var dirs =
        new Directories(
            workDir,
            projectDir,
            projectDir.resolve(SqrlConstants.BUILD_DIR_NAME),
            buildDir,
            buildDir.resolve(SqrlConstants.DEPLOY_DIR_NAME),
            tempDir);

    try (var context = create(dirs)) {
      assertThat(context.getBean(WorkspacePaths.class).pathsBoundary()).isEqualTo(tempDir);
      context.getBean(Packager.class).preprocess(errors);
    }

    assertThat(errors.hasErrors()).isFalse();
    assertThat(buildDir.resolve("main.sqrl")).hasContent(MAIN);
  }

  @Test
  void givenWorkDirOutsideProjectWithoutBoundary_whenPreprocess_thenRejectsThePathsOfTheProject() {
    var dirs =
        new Directories(
            workDir,
            projectDir,
            projectDir.resolve(SqrlConstants.BUILD_DIR_NAME),
            buildDir,
            buildDir.resolve(SqrlConstants.DEPLOY_DIR_NAME));

    try (var context = create(dirs)) {
      assertThat(context.getBean(WorkspacePaths.class).pathsBoundary()).isEqualTo(workDir);
      assertThatThrownBy(() -> context.getBean(Packager.class).preprocess(errors))
          .isInstanceOf(CollectedException.class)
          .hasMessageStartingWith("Value [main.sqrl] for key [script.main] is not valid.");
    }
  }

  private AnnotationConfigApplicationContext create(Directories dirs) {
    var config =
        ConfigLoaderUtils.loadUnresolvedConfig(errors, List.of(projectDir.resolve("package.json")));
    return CompilerContexts.create(errors, dirs, config, ExecutionGoal.COMPILE, false);
  }
}
