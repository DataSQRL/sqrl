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

import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Flink's KryoSerializer builds its Kryo through {@code FlinkScalaKryoInstantiator} when a class of
 * that name with a {@code newKryo} method is on the classpath; it looks in two packages. The shade
 * filter in the {@code pom.xml} of sqrl-cli says why the CLI must not get that Kryo.
 *
 * <p>The test opens the {@code sqrl-cli.jar} that the {@code datasqrl/cmd} image is built from and
 * fails when the jar has such a class: the shade filter was removed, or a dependency upgrade moved
 * the class into an artifact the filter does not name. The copy that iceberg-flink-runtime ships
 * has no {@code newKryo} and may stay.
 *
 * <p>It is here and not in sqrl-cli because the unit and integration test builds skip the shade
 * plugin: the container tests are the ones that run after the jar is built.
 */
class KryoInstantiatorShadedJarIT {

  private static final Path SHADED_JAR = Path.of("..", "..", "sqrl-cli", "target", "sqrl-cli.jar");

  /** The names KryoSerializer tries, in its order. */
  private static final List<String> CLASS_NAMES =
      List.of(
          "org.apache.flink.table.api.runtime.types.FlinkScalaKryoInstantiator",
          "org.apache.flink.runtime.types.FlinkScalaKryoInstantiator");

  @Test
  void givenShadedCliJar_whenKryoInstantiatorsLoaded_thenNoneHasNewKryo() throws Exception {
    assertThat(SHADED_JAR).as("Build sqrl-cli with its shaded jar first").exists();

    var withNewKryo = new ArrayList<String>();

    // The jar and the JDK only, as under java -jar
    try (var jar =
        new URLClassLoader(
            new URL[] {SHADED_JAR.toUri().toURL()}, ClassLoader.getPlatformClassLoader())) {
      for (var className : CLASS_NAMES) {
        if (declaresNewKryo(jar, className)) {
          withNewKryo.add(className);
        }
      }
    }

    assertThat(withNewKryo)
        .as(
            "Classes in sqrl-cli.jar that Flink's KryoSerializer would build its Kryo through:"
                + " exclude them with a filter of the maven-shade-plugin in sqrl-cli/pom.xml")
        .isEmpty();
  }

  private static boolean declaresNewKryo(ClassLoader jar, String className) {
    try {
      return Arrays.stream(jar.loadClass(className).getMethods())
          .anyMatch(method -> method.getName().equals("newKryo"));
    } catch (ClassNotFoundException e) {
      return false;
    }
  }
}
