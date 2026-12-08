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
package com.datasqrl.packager.preprocess;

import static com.datasqrl.packager.preprocess.JBangJars.JBANG_FILE_SHA256;
import static com.datasqrl.packager.preprocess.JBangJars.JBANG_JAR_FORMAT;
import static com.datasqrl.packager.preprocess.JBangJars.JBANG_JAR_FORMAT_VERSION;
import static com.datasqrl.packager.preprocess.JBangJars.JBANG_JAR_NAME;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

import com.datasqrl.error.ErrorCollector;
import com.datasqrl.error.ErrorMessage;
import com.datasqrl.packager.FilePreprocessingPipeline;
import com.datasqrl.util.JBangRunner;
import com.datasqrl.util.JBangRunner.UndeclaredDependency;
import com.google.common.hash.Hashing;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;
import java.util.jar.Attributes;
import java.util.jar.JarOutputStream;
import java.util.jar.Manifest;
import java.util.stream.StreamSupport;
import org.apache.commons.exec.ExecuteException;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class JBangPreprocessorTest {

  @Mock private JBangRunner jBangRunner;
  @Mock private FilePreprocessingPipeline.Context context;

  private JBangPreprocessor underTest;
  private ErrorCollector errors;
  private Path libDir;

  @TempDir Path tempDir;

  @BeforeEach
  void setUp() throws IOException {
    libDir = tempDir.resolve("lib");
    Files.createDirectories(libDir);

    when(context.libDir()).thenReturn(libDir);
    when(context.createNewBuildFile(any()))
        .thenAnswer(inv -> tempDir.resolve((Path) inv.getArgument(0)));
    when(jBangRunner.isJBangAvailable()).thenReturn(true);

    errors = ErrorCollector.root();
    underTest = new JBangPreprocessor(jBangRunner, errors);
  }

  @Test
  void given_jbangNotAvailable_when_process_then_skipsProcessing() throws IOException {
    when(jBangRunner.isJBangAvailable()).thenReturn(false);
    var javaFile = createJavaFile("ValidUDF.java", validScalarFunctionContent());

    underTest.process(javaFile, context);
    underTest.complete();

    verifyNoInteractions(context);
    verify(jBangRunner, never()).buildJar(any(), any());
  }

  @Test
  void given_nonJavaFile_when_process_then_skipsProcessing() throws IOException {
    var textFile = tempDir.resolve("test.txt");
    Files.writeString(textFile, "some content");

    underTest.process(textFile, context);
    underTest.complete();

    verifyNoInteractions(context);
    verify(jBangRunner, never()).buildJar(any(), any());
  }

  @Test
  void given_jbangFileWithoutDepsComment_when_process_then_processesFile() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class TestClass extends ScalarFunction {
        }
        """;
    var javaFile = createJavaFile("TestClass.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
    verify(context).createNewBuildFile(Path.of("TestClass.function.json"));
  }

  @Test
  void givenJbangJarWithMatchingFileHash_whenProcess_thenSkipsExportAndRegistersCachedJar()
      throws IOException {
    var content = validScalarFunctionContent();
    var javaFile = createJavaFile("TestClass.java", content);
    createJbangJar("SimpleUDF", sha256Hash(content));

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verify(context).createNewBuildFile(Path.of("SimpleUDF.function.json"));
    verify(context).copyToLib(tempDir.resolve(JBANG_JAR_NAME), JBANG_JAR_NAME);
  }

  @Test
  void givenJbangJarWithDifferentFileHash_whenProcess_thenExportsJar() throws IOException {
    var javaFile = createJavaFile("TestClass.java", validScalarFunctionContent());
    createJbangJar("SimpleUDF", "stale-hash");

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
  }

  @ParameterizedTest
  @NullSource
  @ValueSource(strings = "2")
  void givenJbangJarWithMatchingFileHashInOlderFormat_whenProcess_thenExportsJar(String format)
      throws IOException {
    var content = validScalarFunctionContent();
    var javaFile = createJavaFile("TestClass.java", content);
    // JARs in older formats bundle what is provided now, e.g. format 2 bundles Iceberg
    createJbangJar("SimpleUDF", sha256Hash(content), format);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
  }

  @Test
  void givenUdfUsingUndeclaredDependencies_whenComplete_thenWarns() throws IOException {
    var javaFile = createJavaFile("SimpleUDF.java", validScalarFunctionContent());
    when(jBangRunner.buildJar(any(), any()))
        .thenReturn(
            List.of(
                new UndeclaredDependency(
                    "commons-lang3-3.18.0.jar",
                    new TreeSet<>(Set.of("org.apache.commons.lang3")),
                    new TreeSet<>(Set.of("SimpleUDF"))),
                new UndeclaredDependency(
                    "icu4j-67.1.jar",
                    new TreeSet<>(Set.of("com.ibm.icu.lang", "com.ibm.icu.text")),
                    new TreeSet<>(Set.of("OtherUDF", "SimpleUDF")))));

    underTest.process(javaFile, context);
    underTest.complete();

    assertThat(StreamSupport.stream(errors.spliterator(), false))
        .filteredOn(ErrorMessage::isWarning)
        .singleElement()
        .extracting(ErrorMessage::getMessage)
        .isEqualTo(
            "JBang UDFs use libraries that only come with the provided Flink dependencies:"
                + " commons-lang3-3.18.0.jar (org.apache.commons.lang3, used by SimpleUDF),"
                + " icu4j-67.1.jar (com.ibm.icu.lang, com.ibm.icu.text, used by OtherUDF,"
                + " SimpleUDF). The JBang JAR does not bundle them, and the Flink runtime might not"
                + " provide them, so declare them with //DEPS.");
    verify(context).createNewBuildFile(Path.of("SimpleUDF.function.json"));
  }

  @Test
  void given_validScalarFunctionWithPackage_when_process_then_createsManifestAndExportsJar()
      throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        package com.example.udfs;

        public class MyUDF extends ScalarFunction {
        }
        """;
    var javaFile = createJavaFile("MyUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
    verify(context).createNewBuildFile(Path.of("MyUDF.function.json"));
  }

  @Test
  void given_validScalarFunctionWithoutPackage_when_process_then_createsManifestAndExportsJar()
      throws IOException {
    var javaFile = createJavaFile("SimpleUDF.java", validScalarFunctionContent());

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
    verify(context).createNewBuildFile(Path.of("SimpleUDF.function.json"));
  }

  @Test
  void given_validTableFunctionWithMultilineDeclaration_when_process_then_createsManifest()
      throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?

        public class MultiLineUDF
            extends TableFunction {
        }
        """;
    var javaFile = createJavaFile("MultiLineUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
    verify(context).createNewBuildFile(Path.of("MultiLineUDF.function.json"));
  }

  @Test
  void given_classNotExtendingFlinkUDF_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        //DEPS some.library:artifact:1.0.0

        public class NotAUDF extends SomeOtherClass {
        }
        """;
    var javaFile = createJavaFile("NotAUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void given_multiplePublicClasses_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class FirstUDF extends ScalarFunction {
        }

        public class SecondUDF extends TableFunction {
        }
        """;
    var javaFile = createJavaFile("MultipleClasses.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void given_noPublicClassFound_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        class PrivateClass extends ScalarFunction {
        }
        """;
    var javaFile = createJavaFile("PrivateClass.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void given_classWithoutExtendsStatement_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class NoExtendsClass {
        }
        """;
    var javaFile = createJavaFile("NoExtendsClass.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void givenJbangExportFails_whenComplete_thenThrowsFatalErrorWithJbangOutput() throws IOException {
    var javaFile = createJavaFile("FailingUDF.java", validScalarFunctionContent());
    doThrow(new ExecuteException("error: package org.apache.flink does not exist", 1))
        .when(jBangRunner)
        .buildJar(any(), any());

    underTest.process(javaFile, context);

    assertThatThrownBy(() -> underTest.complete())
        .hasMessageContaining("Failed to build JBang UDF(s)")
        .hasMessageContaining("error: package org.apache.flink does not exist");

    verifyExportedFiles(javaFile);
    verify(context, never()).createNewBuildFile(any());
  }

  @Test
  void givenIoExceptionDuringExport_whenComplete_thenThrowsFatalError() throws IOException {
    var javaFile = createJavaFile("IOFailUDF.java", validScalarFunctionContent());
    doThrow(new IOException("IO failure")).when(jBangRunner).buildJar(any(), any());

    underTest.process(javaFile, context);

    assertThatThrownBy(() -> underTest.complete()).hasMessageContaining("IO failure");

    verifyExportedFiles(javaFile);
    verify(context, never()).createNewBuildFile(any());
  }

  @Test
  void given_aggregateFunctionWithSimpleClassName_when_process_then_matchesParentClass()
      throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class MyAggregateUDF extends AggregateFunction {
        }
        """;
    var javaFile = createJavaFile("MyAggregateUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
    verify(context).createNewBuildFile(Path.of("MyAggregateUDF.function.json"));
  }

  @Test
  void given_javaFileWithFlinkDeps_when_process_then_accepted() throws IOException {
    var content =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        //DEPS org.apache.flink:flink-table-common:2.1.0

        public class MyUDF extends ScalarFunction {
        }
        """;
    var javaFile = createJavaFile("MyUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verifyExportedFiles(javaFile);
  }

  @Test
  void given_plainJavaFileWithNoUdfClass_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        public class UtilityHelper {
            public static String format(String input) {
                return input.trim();
            }
        }
        """;
    var javaFile = createJavaFile("UtilityHelper.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void given_javaFileWithoutShebang_when_process_then_skipsProcessing() throws IOException {
    var content =
        """
        public class MyUDF extends ScalarFunction {
        }
        """;
    var javaFile = createJavaFile("MyUDF.java", content);

    underTest.process(javaFile, context);
    underTest.complete();

    verify(jBangRunner, never()).buildJar(any(), any());
    verifyNoInteractions(context);
  }

  @Test
  void given_multipleJbangFiles_when_complete_then_batchesIntoSingleExportCall()
      throws IOException {
    var content1 =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class FirstUDF extends ScalarFunction {
        }
        """;
    var content2 =
        """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class SecondUDF extends TableFunction {
        }
        """;
    var file1 = createJavaFile("FirstUDF.java", content1);
    var file2 = createJavaFile("SecondUDF.java", content2);

    underTest.process(file1, context);
    underTest.process(file2, context);
    underTest.complete();

    verifyExportedFiles(file1, file2);
    verify(context).createNewBuildFile(Path.of("FirstUDF.function.json"));
    verify(context).createNewBuildFile(Path.of("SecondUDF.function.json"));
  }

  private Path createJavaFile(String filename, String content) throws IOException {
    var file = tempDir.resolve(filename);
    Files.writeString(file, content);
    return file;
  }

  private void verifyExportedFiles(Path... expectedFiles) throws IOException {
    verify(jBangRunner)
        .buildJar(
            argThat(
                jBangFiles ->
                    jBangFiles.stream()
                        .map(JBangPreprocessor.JBangFileInfo::file)
                        .toList()
                        .equals(List.of(expectedFiles))),
            any());
  }

  private void createJbangJar(String udfClassName, String sha256Hash) throws IOException {
    createJbangJar(udfClassName, sha256Hash, JBANG_JAR_FORMAT_VERSION);
  }

  private void createJbangJar(String udfClassName, String sha256Hash, String format)
      throws IOException {
    var manifest = new Manifest();
    manifest.getMainAttributes().put(Attributes.Name.MANIFEST_VERSION, "1.0");
    if (format != null) {
      manifest.getMainAttributes().putValue(JBANG_JAR_FORMAT, format);
    }
    var attributes = new Attributes();
    attributes.putValue(JBANG_FILE_SHA256, sha256Hash);
    manifest.getEntries().put(udfClassName, attributes);
    try (var ignored =
        new JarOutputStream(Files.newOutputStream(tempDir.resolve(JBANG_JAR_NAME)), manifest)) {
      // The manifest is sufficient for JBang JAR validity checks.
    }
  }

  private String sha256Hash(String content) {
    return Hashing.sha256().hashString(content, StandardCharsets.UTF_8).toString();
  }

  private String validScalarFunctionContent() {
    return """
        ///usr/bin/env jbang "$0" "$@" ; exit $?
        public class SimpleUDF extends ScalarFunction {
        }
        """;
  }
}
