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
package com.datasqrl.util;

import com.datasqrl.canonicalizer.NameCanonicalizer;
import com.datasqrl.compile.CompilationProcess;
import com.datasqrl.compile.DagWriter;
import com.datasqrl.config.PlannerComponents;
import com.datasqrl.config.WorkspacePaths;
import com.datasqrl.loaders.resolver.FileResourceResolver;
import com.datasqrl.loaders.resolver.ResourceResolver;
import com.datasqrl.packager.FilePreprocessingPipeline;
import com.datasqrl.packager.Packager;
import com.datasqrl.packager.SourceFiles;
import com.datasqrl.packager.preprocess.CopyStaticDataPreprocessor;
import com.datasqrl.packager.preprocess.DataContractPreprocessor;
import com.datasqrl.packager.preprocess.JBangPreprocessor;
import com.datasqrl.packager.preprocess.JarPreprocessor;
import com.datasqrl.packager.preprocess.SqrlPreprocessor;
import java.nio.file.Path;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;

@Configuration
@Import({
  PlannerComponents.class,
  CompilationProcess.class,
  DagWriter.class,
  FilePreprocessingPipeline.class,
  Packager.class,
  SourceFiles.class,
  CopyStaticDataPreprocessor.class,
  DataContractPreprocessor.class,
  JarPreprocessor.class,
  JBangPreprocessor.class,
  SqrlPreprocessor.class
})
public class SqrlInjector {

  @Bean
  public WorkspacePaths workspacePaths(
      @Qualifier("workspaceDir") Path workspaceDir,
      @Qualifier("buildDir") Path buildDir,
      @Qualifier("targetDir") Path targetDir,
      @Qualifier("projectRoot") Path projectRoot,
      @Qualifier("pathsBoundary") Path pathsBoundary) {

    return new WorkspacePaths(workspaceDir, buildDir, targetDir, projectRoot, pathsBoundary);
  }

  @Bean
  public ResourceResolver resourceResolver(WorkspacePaths workspacePaths) {
    return new FileResourceResolver(workspacePaths.buildDir());
  }

  @Bean
  public NameCanonicalizer nameCanonicalizer() {
    return NameCanonicalizer.SYSTEM;
  }

  @Bean
  public JBangRunner jBangRunner(@Qualifier("internalTestExec") Boolean internalTestExec) {
    return internalTestExec ? JBangRunner.disabled() : JBangRunner.create();
  }
}
