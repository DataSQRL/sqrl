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
package com.datasqrl.packager;

import static com.google.common.base.Preconditions.checkArgument;

import com.datasqrl.config.SqrlConstants;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.error.ErrorCollector;
import com.datasqrl.io.schema.TableSchemaFactory;
import com.datasqrl.packager.preprocess.Preprocessor;
import com.datasqrl.util.FilenameAnalyzer;
import java.io.IOException;
import java.nio.file.FileVisitOption;
import java.nio.file.FileVisitResult;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.SimpleFileVisitor;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.EnumSet;
import java.util.HashSet;
import java.util.Optional;
import java.util.Set;
import lombok.RequiredArgsConstructor;
import lombok.SneakyThrows;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Component;

/**
 * Helps to preprocess files which means 1) copying all relevant files into the build directory
 * (preserving relative paths) 2) running all registered preprocessors for more elaborate
 * preprocessing than just copying files.
 *
 * <p>Symbolic links are followed as long as they stay inside the workspace, which is considered
 * safe to read. A link that leads outside is skipped, so that the build holds no file from outside
 * the workspace, with a warning unless it is in a hidden folder.
 */
@Component
public class FilePreprocessingPipeline {

  private final WorkspacePaths workspacePaths;
  private final Path buildBaseDir;
  private final Set<Preprocessor> preprocessors;
  private final SourceFiles sourceFiles;

  public FilePreprocessingPipeline(
      WorkspacePaths workspacePaths,
      @Qualifier("buildBaseDir") Path buildBaseDir,
      Set<Preprocessor> preprocessors,
      SourceFiles sourceFiles) {
    this.workspacePaths = workspacePaths;
    this.buildBaseDir = buildBaseDir;
    this.preprocessors = preprocessors;
    this.sourceFiles = sourceFiles;
  }

  public void run(Path sourceDir, ErrorCollector errors) throws IOException {
    run(sourceDir, workspacePaths.buildDir(), Optional.empty(), errors);
  }

  /** Preprocesses an included project into the build directory of its namespace. */
  public void runInclude(Path includeDir, String namespace, ErrorCollector errors)
      throws IOException {
    run(includeDir, workspacePaths.getIncludePath(namespace), Optional.of(namespace), errors);
  }

  private void run(
      Path sourceDir, Path buildDir, Optional<String> includeNamespace, ErrorCollector errors)
      throws IOException {
    Files.walkFileTree(
        sourceDir,
        EnumSet.of(FileVisitOption.FOLLOW_LINKS),
        Integer.MAX_VALUE,
        new PathVisitor(sourceDir, buildBaseDir, buildDir, includeNamespace, errors));
    preprocessors.forEach(Preprocessor::complete);
  }

  private static Set<String> getCopyExtensions() {
    Set<String> copyExtensions = new HashSet<>(TableSchemaFactory.factoriesByExtension().keySet());
    copyExtensions.add(SqrlConstants.SQL_EXTENSION);
    copyExtensions.add(SqrlConstants.GRAPHQL_EXTENSION);
    copyExtensions.add(SqrlConstants.CONFIG_EXTENSION);
    copyExtensions.add(SqrlConstants.GRAPHQL_SCHEMA_EXTENSION);
    // MCP apps
    copyExtensions.add(SqrlConstants.HTML_EXTENSION);
    return copyExtensions;
  }

  @RequiredArgsConstructor
  private class PathVisitor extends SimpleFileVisitor<Path> {

    private static final FilenameAnalyzer FILENAME_ANALYZER =
        FilenameAnalyzer.of(getCopyExtensions());

    private final Deque<Context> ctxDeque = new ArrayDeque<>();

    private final Path sourceDir;
    private final Path buildBaseDir;
    private final Path buildDir;
    private final Optional<String> includeNamespace;
    private final ErrorCollector errors;

    @Override
    public FileVisitResult preVisitDirectory(Path dir, BasicFileAttributes attrs) {
      if (dir.startsWith(buildBaseDir) || isLinkOutside(dir)) {
        return FileVisitResult.SKIP_SUBTREE;
      }

      var currentCtx = ctxDeque.peek();
      if (currentCtx == null) {
        currentCtx =
            new Context(
                sourceDir,
                buildDir,
                workspacePaths.getUdfPath(),
                workspacePaths.getDataPath(),
                includeNamespace,
                errors,
                sourceFiles);
      }

      ctxDeque.push(currentCtx.getSubContext(dir));

      return FileVisitResult.CONTINUE;
    }

    @Override
    public FileVisitResult postVisitDirectory(Path dir, IOException exc) throws IOException {
      ctxDeque.pop();

      return super.postVisitDirectory(dir, exc);
    }

    @Override
    public FileVisitResult visitFile(Path file, BasicFileAttributes attrs) {
      if (Files.isRegularFile(file) && !isLinkOutside(file)) {

        var ctx = ctxDeque.peek();
        if (FILENAME_ANALYZER.analyze(file).isPresent()) {
          ctx.copyToBuild(file);
        }

        preprocessors.forEach(p -> p.process(file, ctx));
      }

      return FileVisitResult.CONTINUE;
    }

    /**
     * Returns whether the path is a symbolic link that leads outside the workspace, and warns if
     * so. Checking the links is enough: the visitor skips a directory link that leads outside, so
     * every other path below a directory inside the workspace resolves inside it.
     *
     * <p>A link in a hidden folder, such as the skills that a coding agent links into {@code
     * .claude/skills}, is skipped without a warning: it holds tool files, not project sources, and
     * SQRL imports cannot name a hidden folder.
     */
    private boolean isLinkOutside(Path path) {
      if (!Files.isSymbolicLink(path) || workspacePaths.projectPaths().isInsideWorkspace(path)) {
        return false;
      }
      var relativePath = sourceDir.relativize(path);
      if (!isHidden(relativePath)) {
        errors.warn(
            "Skipped the symbolic link '%s'%s, because it leads outside the workspace",
            relativePath,
            includeNamespace
                .map(namespace -> " of the included project '%s'".formatted(namespace))
                .orElse(""));
      }
      return true;
    }

    private static boolean isHidden(Path relativePath) {
      for (var name : relativePath) {
        if (name.toString().startsWith(".")) {
          return true;
        }
      }
      return false;
    }
  }

  public record Context(
      Path sourceDir,
      Path buildDir,
      Path libDir,
      Path dataDir,
      Optional<String> includeNamespace,
      ErrorCollector errorCollector,
      SourceFiles sourceFiles) {

    private Path getRelativeBuildPath(Path srcPath) {
      checkArgument(Files.isDirectory(srcPath));
      var absolutePath = srcPath.toAbsolutePath().normalize();
      var absoluteSourceDir = sourceDir.toAbsolutePath().normalize();
      if (!absolutePath.startsWith(absoluteSourceDir)) {
        throw new IllegalArgumentException("File is not under the source directory: " + srcPath);
      }
      Path relativePath = absoluteSourceDir.relativize(absolutePath);
      return buildDir.resolve(relativePath);
    }

    @SneakyThrows
    public Path createNewBuildFile(Path file) {
      Path result;
      if (file.getNameCount() > 1) {
        result = getRelativeBuildPath(file.getParent()).resolve(file.getFileName());
      } else {
        result = buildDir.resolve(file);
      }

      ensureDirectoryExists(result.getParent());
      return result;
    }

    public Context getSubContext(Path newSourceDir) {
      return new Context(
          newSourceDir,
          getRelativeBuildPath(newSourceDir),
          libDir,
          dataDir,
          includeNamespace,
          errorCollector,
          sourceFiles);
    }

    /** Copies a source file into the build directory, using its overlaid content if any. */
    @SneakyThrows
    public Path copyToBuild(Path file) {
      var destination = getRelativeBuildPath(file.getParent());
      var overlay = sourceFiles.getOverlay(file);
      Path buildFile;
      if (overlay.isPresent()) {
        buildFile = destination.resolve(file.getFileName());
        ensureDirectoryExists(destination);
        Files.writeString(buildFile, overlay.get());
      } else {
        buildFile = copy(file, destination);
      }
      sourceFiles.recordBuildFile(buildFile, file);
      return buildFile;
    }

    public void copyToData(Path file) {
      copy(file, dataDir);
    }

    public void copyToLib(Path file, String fileName) {
      copy(file, libDir, fileName);
    }

    private Path copy(Path file, Path targetDir) {
      return copy(file, targetDir, file.getFileName().toString());
    }

    @SneakyThrows
    private Path copy(Path file, Path targetDir, String fileName) {
      var copyPath = targetDir.resolve(fileName);
      ensureDirectoryExists(targetDir);

      return Files.copy(file, copyPath, StandardCopyOption.REPLACE_EXISTING);
    }

    @SneakyThrows
    private void ensureDirectoryExists(Path dir) {
      if (!Files.isDirectory(dir)) {
        Files.createDirectories(dir);
      }
    }
  }
}
