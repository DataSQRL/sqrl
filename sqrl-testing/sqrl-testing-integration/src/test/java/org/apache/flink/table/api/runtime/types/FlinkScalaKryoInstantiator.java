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
package org.apache.flink.table.api.runtime.types;

/**
 * Shadows the class of the same name in flink-table-api-scala for the pipelines these tests run in
 * this JVM.
 *
 * <p>With the real class on the classpath, Flink's KryoSerializer builds its Kryo through it, and
 * that Kryo creates objects without running a constructor (FLINK-37546). Iceberg's table
 * maintenance operators then fail on {@code SerializableMap}. iceberg-flink-runtime ships this same
 * empty class, but comes after flink-table-api-scala on the test classpath. The CLI jar drops the
 * real class in its shade configuration.
 */
public class FlinkScalaKryoInstantiator {}
