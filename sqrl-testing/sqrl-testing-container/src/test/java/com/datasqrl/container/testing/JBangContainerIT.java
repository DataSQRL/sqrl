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
package com.datasqrl.container.testing;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

class JBangContainerIT {

  @RegisterExtension static SqrlContainerExtension sqrl = new SqrlContainerExtension("jbang");

  @Test
  void givenProjectWithJBangJarExport_whenTestCommandExecuted_thenCompileAndTestSuccessful()
      throws Exception {
    var res = sqrl.sqrlCmd("test", "package.json");

    assertThat(res.logs()).contains("MyTableTest", "MyAsyncTableTest", "BUILD SUCCESS");
    assertThat(res.logs()).doesNotContain("only come with the provided Flink dependencies");

    var fatJar = sqrl.getTestDir().resolve("build/deploy/flink/lib/jbang-udfs.jar");
    assertThat(fatJar).exists().isRegularFile();
    assertThat(Files.size(fatJar))
        .as("JBang JAR should only contain UDF classes and declared //DEPS, not Flink")
        .isLessThan(1_000_000L);
    try (var jar = new JarFile(fatJar.toFile())) {
      var entryNames = jar.stream().map(JarEntry::getName).toList();
      assertThat(entryNames).contains("MyScalarFunction.class", "com/google/gson/Gson.class");
      assertThat(entryNames).noneMatch(name -> name.startsWith("org/apache/flink/"));
    }
  }
}
