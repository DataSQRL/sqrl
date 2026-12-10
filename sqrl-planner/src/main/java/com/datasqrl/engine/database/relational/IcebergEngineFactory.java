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
package com.datasqrl.engine.database.relational;

import com.datasqrl.config.EngineFactory;
import com.datasqrl.engine.database.DatabaseEngineFactory;
import com.google.auto.service.AutoService;

@AutoService(EngineFactory.class)
public class IcebergEngineFactory implements DatabaseEngineFactory {

  public static final String ENGINE_NAME = "iceberg";

  /** The optional connector template whose options mutation tables get on top of the engine's. */
  public static final String MUTATION_CONNECTOR_NAME = ENGINE_NAME + "-mutation";

  @Override
  public String getEngineName() {
    return ENGINE_NAME;
  }

  @Override
  public Class getFactoryClass() {
    return IcebergEngine.class;
  }
}
