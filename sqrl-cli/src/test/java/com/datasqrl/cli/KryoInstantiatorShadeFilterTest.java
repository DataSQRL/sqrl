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
package com.datasqrl.cli;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.File;
import java.io.IOException;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.xpath.XPathConstants;
import javax.xml.xpath.XPathFactory;
import org.junit.jupiter.api.Test;
import org.w3c.dom.Element;
import org.w3c.dom.NodeList;

/**
 * Flink's KryoSerializer builds its Kryo through {@code FlinkScalaKryoInstantiator} when that class
 * is on the classpath and has a {@code newKryo} method. The shade filter in {@code pom.xml} says
 * why the CLI must not get that Kryo. {@code sqrl-cli.jar} is one flat classpath, so the filters
 * have to drop the class from every artifact that brings it. The copy that iceberg-flink-runtime
 * ships has no {@code newKryo} and may stay.
 *
 * <p>The test fails when a dependency upgrade moves the class into another artifact, or renames the
 * artifact, and the shade filter no longer names it.
 */
class KryoInstantiatorShadeFilterTest {

  private static final String CLASS_NAME =
      "org.apache.flink.table.api.runtime.types.FlinkScalaKryoInstantiator";
  private static final String CLASS_FILE = CLASS_NAME.replace('.', '/') + ".class";

  @Test
  void givenArtifactsWithFlinksKryoInstantiator_whenShaded_thenAFilterDropsItFromEachOfThem()
      throws Exception {
    var filters = shadeFilters();
    var shipped = new ArrayList<String>();

    for (var classFile : Collections.list(getClass().getClassLoader().getResources(CLASS_FILE))) {
      var artifactId = artifactId(classFile);
      if (declaresNewKryo(classFile)
          && filters.stream().noneMatch(filter -> filter.drops(artifactId, CLASS_FILE))) {
        shipped.add(artifactId);
      }
    }

    assertThat(shipped)
        .as(
            "Artifacts that would put Flink's %s into sqrl-cli.jar: exclude the class from each"
                + " of them with a filter of the maven-shade-plugin in pom.xml",
            CLASS_NAME)
        .isEmpty();
  }

  /** Whether this copy of the class has the method that KryoSerializer looks up and calls. */
  private static boolean declaresNewKryo(URL classFile) throws IOException {
    byte[] bytes;
    try (var in = classFile.openStream()) {
      bytes = in.readAllBytes();
    }

    // A loader of its own, because the test's loader only ever returns the first copy
    var loader =
        new ClassLoader(KryoInstantiatorShadeFilterTest.class.getClassLoader()) {
          Class<?> define() {
            return defineClass(CLASS_NAME, bytes, 0, bytes.length);
          }
        };

    return Arrays.stream(loader.define().getMethods())
        .anyMatch(method -> method.getName().equals("newKryo"));
  }

  /** The artifact id of a jar in the local repository: {@code <artifactId>/<version>/<jar>}. */
  private static String artifactId(URL classFile) throws IOException {
    var jar = ((JarURLConnection) classFile.openConnection()).getJarFileURL();

    return Path.of(jar.getPath()).getParent().getParent().getFileName().toString();
  }

  private static List<ShadeFilter> shadeFilters() throws Exception {
    var pom = DocumentBuilderFactory.newInstance().newDocumentBuilder().parse(new File("pom.xml"));
    var nodes =
        (NodeList)
            XPathFactory.newInstance()
                .newXPath()
                .evaluate(
                    "//plugin[artifactId='maven-shade-plugin']//filter",
                    pom,
                    XPathConstants.NODESET);

    var filters = new ArrayList<ShadeFilter>();
    for (var i = 0; i < nodes.getLength(); i++) {
      var filter = (Element) nodes.item(i);
      var artifact = filter.getElementsByTagName("artifact").item(0).getTextContent().trim();
      var excludes = new ArrayList<String>();
      var excludeNodes = filter.getElementsByTagName("exclude");
      for (var j = 0; j < excludeNodes.getLength(); j++) {
        excludes.add(excludeNodes.item(j).getTextContent().trim());
      }
      filters.add(new ShadeFilter(artifact.substring(artifact.indexOf(':') + 1), excludes));
    }

    return filters;
  }

  /** A filter of the maven-shade-plugin: the artifact id pattern and the excluded paths. */
  private record ShadeFilter(String artifactIdPattern, List<String> excludes) {

    boolean drops(String artifactId, String path) {
      return glob(artifactIdPattern).matcher(artifactId).matches()
          && excludes.stream().anyMatch(exclude -> glob(exclude).matcher(path).matches());
    }

    /** {@code *} is any text within a path segment, {@code **} any text. */
    private static Pattern glob(String glob) {
      var regex =
          Arrays.stream(glob.split("\\*\\*", -1))
              .map(
                  part ->
                      Arrays.stream(part.split("\\*", -1))
                          .map(Pattern::quote)
                          .collect(Collectors.joining("[^/]*")))
              .collect(Collectors.joining(".*"));

      return Pattern.compile(regex);
    }
  }
}
