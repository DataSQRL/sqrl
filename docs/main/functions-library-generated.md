# Library Functions

DataSQRL provides extended library functions that can be imported into your SQRL scripts. These functions offer specialized capabilities for mathematical operations, data processing, AI integration, and external system connectivity.

Library functions must be imported into the SQRL script via one of the following `IMPORT` statements:

```sql
IMPORT stdlib.library-name.*; --imports all functions in the library
IMPORT stdlib.library-name.function-name; --imports a single function by name
IMPORT stdlib.library-name.function-name AS myName; --imports a single function under a given name
```
## Math Functions

| Function | Description | Import     | Requirements |
|----------|-------------|------------|--------------|
| `cbrt(double)` | Calculates the cube root of a number. For example, `cbrt(27.0)` returns `3.0`, which is the cube root of 27.0. | `IMPORT stdlib.math.cbrt;` |  |
| `copy_sign(double, double)` | Returns the first argument with the sign of the second argument. For example, `copy_sign(2.0, -3.0)` returns `-2.0`. | `IMPORT stdlib.math.copy_sign;` |  |
| `expm1(double)` | Calculates e^x - 1 with better precision for small values. For example, `expm1(0.0)` returns `0.0`, as `e^0 - 1 = 0`. | `IMPORT stdlib.math.expm1;` |  |
| `hypot(double, double)` | Computes sqrt(x² + y²) without intermediate overflow or underflow. For example, `hypot(3.0, 4.0)` returns `5.0`, which is the hypotenuse of a 3-4-5 triangle. | `IMPORT stdlib.math.hypot;` |  |
| `log1p(double)` | Computes the natural logarithm of 1 + x (log(1 + x)) accurately for small x. For example, `log1p(0.0)` returns `0.0` as `log(1 + 0) = 0`. | `IMPORT stdlib.math.log1p;` |  |
| `next_after(double, double)` | Returns the next floating-point number towards the direction of the second argument. For example, `next_after(1.0, 2.0)` returns the next representable number after 1.0. | `IMPORT stdlib.math.next_after;` |  |
| `scalb(double, bigint)` | Multiplies a floating-point number by 2 raised to the power of an integer. For example, `scalb(1.0, 3)` returns `8.0` as `1.0 * 2^3 = 8.0`. | `IMPORT stdlib.math.scalb;` |  |
| `ulp(double)` | Returns the size of the unit in the last place (ULP) of the argument. For example, `ulp(1.0)` returns the ULP of 1.0. | `IMPORT stdlib.math.ulp;` |  |
| `binomial_distribution(bigint, double, bigint)` | Calculates the probability of obtaining a number of successes in a fixed number of trials for a binomial distribution. For example, `binomial_distribution(10, 0.5, 5)` returns the probability of 5 successes out of 10 trials with a 50% success rate. | `IMPORT stdlib.math.binomial_distribution;` |  |
| `exponential_distribution(double, double)` | Evaluates the probability density or cumulative distribution of an exponential distribution. For example, `exponential_distribution(1.0, 2.0)` returns the exponential distribution's probability for a given rate and time. | `IMPORT stdlib.math.exponential_distribution;` |  |
| `normal_distribution(double, double, double)` | Evaluates the cumulative distribution function for a normal (Gaussian) distribution. For example, `normal_distribution(0.0, 1.0, 1.0)` returns the probability for a standard normal distribution with mean 0 and standard deviation 1. | `IMPORT stdlib.math.normal_distribution;` |  |
| `poisson_distribution(double, bigint)` | Evaluates the probability mass function of a Poisson-distributed random variable. For example, `poisson_distribution(1.0, 5)` returns the probability of observing 5 events when the average event rate is 1.0. | `IMPORT stdlib.math.poisson_distribution;` |  |

## Iceberg Functions

| Function | Description | Import     | Requirements |
|----------|-------------|------------|--------------|
| `read_partition_sizes(String warehouse, String catalogType, String catalogName, String databaseName, String tableName)` | Calculates the total size on disk in bytes for each partition in an Iceberg table. | `IMPORT stdlib.iceberg.read_partition_sizes;` |  |
| `delete_duplicated_data(String warehouse, String catalogType, String catalogName, String databaseName, String tableName, Long maxTimeBucket, Map[Map[String, String], Integer] partitionSet)` | Deletes duplicated data from an Iceberg table based on partition specifications and time bucket constraints. | `IMPORT stdlib.iceberg.delete_duplicated_data;` |  |

## Openai Functions

| Function | Description | Import     | Requirements |
|----------|-------------|------------|--------------|
| `completions(String prompt, String model_name)` | Generates a completion for the given prompt using the specified OpenAI model. For example, `completions('What is AI?', 'gpt-6-luna')` returns a possible response to the prompt. | `IMPORT stdlib.openai.completions;` | Set OPENAI_API_KEY environment variable |
| `completions(String prompt, String model_name, Integer maxOutputTokens)` | Generates a completion for the given prompt using the specified OpenAI model, with an upper limit on the number of output tokens. For example, `completions('What is AI?', 'gpt-6-luna', 100)` returns a possible response to the prompt, limited to 100 characters. | `IMPORT stdlib.openai.completions;` | Set OPENAI_API_KEY environment variable |
| `completions(String prompt, String model_name, Integer maxOutputTokens, Double temperature)` | Generates a completion for the given prompt using the specified OpenAI model, with an upper limit on the number of output tokens and a specified temperature. With GPT-6 Luna, use the overload that also accepts reasoningEffort and set it to `none`. | `IMPORT stdlib.openai.completions;` | Set OPENAI_API_KEY environment variable |
| `completions(String prompt, String model_name, Integer maxOutputTokens, Double temperature, Double topP)` | Generates a completion for the given prompt using the specified OpenAI model, with an upper limit on the number of output tokens, a specified temperature, and a specified top-p value. With GPT-6 Luna, use the overload that also accepts reasoningEffort and set it to `none`. | `IMPORT stdlib.openai.completions;` | Set OPENAI_API_KEY environment variable |
| `completions(String prompt, String model_name, Integer maxOutputTokens, Double temperature, Double topP, String reasoningEffort)` | Generates a completion with a reasoning-effort setting. For GPT-6 Luna custom sampling requires reasoningEffort to be `none`; for example, `completions('What is AI?', 'gpt-6-luna', 100, 0.5, 1.0, 'none')`. | `IMPORT stdlib.openai.completions;` | Set OPENAI_API_KEY environment variable |
| `extract_json(String prompt, String model_name)` | Extracts JSON data from the given prompt using the specified OpenAI model. For example, `extract_json('What is AI?', 'gpt-6-luna')` returns any relevant JSON data for the prompt. | `IMPORT stdlib.openai.extract_json;` | Set OPENAI_API_KEY environment variable |
| `extract_json(String prompt, String model_name, Double temperature)` | Extracts JSON data from the given prompt using the specified OpenAI model and a specified temperature. With GPT-6 Luna, use the overload that also accepts a JSON schema and reasoningEffort, and set reasoningEffort to `none`. | `IMPORT stdlib.openai.extract_json;` | Set OPENAI_API_KEY environment variable |
| `extract_json(String prompt, String model_name, Double temperature, Double topP)` | Extracts JSON data from the given prompt using the specified OpenAI model, with a specified temperature and top-p value. With GPT-6 Luna, use the overload that also accepts a JSON schema and reasoningEffort, and set reasoningEffort to `none`. | `IMPORT stdlib.openai.extract_json;` | Set OPENAI_API_KEY environment variable |
| `extract_json(String prompt, String model_name, Double temperature, Double topP, String jsonSchema, String reasoningEffort)` | Extracts JSON data with an optional JSON schema and reasoning-effort setting. For models that support custom sampling in non-reasoning mode, set reasoningEffort to `none`. | `IMPORT stdlib.openai.extract_json;` | Set OPENAI_API_KEY environment variable |
| `vector_embed(String text, String model_name)` | Embeds the given text into a vector using the specified OpenAI model. For example, `vector_embed('What is AI?', 'text-embedding-ada-002')` returns a vector representation of the text. | `IMPORT stdlib.openai.vector_embed;` | Set OPENAI_API_KEY environment variable |

## Typesafe Functions

| Function | Description | Import     | Requirements |
|----------|-------------|------------|--------------|
| `typesafe_classify(Table input, Descriptor state, Descriptor noul, Descriptor choice, Descriptor score, String model, String on_error, Descriptor on_time)` | Process table function that classifies each row of an insert-only table with TypeSafe AI's Jev model. It appends one typed `<question>_answer` column per question column, then `_model` and, with `on_error => 'NULL'`, `_error`. Answer types are derived from the question column types during planning, so a malformed question fails planning instead of the running job. At least one of `noul`, `choice` and `score` is required. `model` defaults to `jev-latest`, `on_error` defaults to `FAIL`, and `on_time` is required if the input has an event-time attribute. For example, `SELECT * FROM typesafe_classify(input => TABLE cases, state => DESCRIPTOR(case_file), choice => DESCRIPTOR(q_purpose), model => 'jev-1.13.0')` appends the typed `q_purpose_answer` column. See `stdlib/stdlib-typesafe/README.md` for the question column shapes. | `IMPORT stdlib.typesafe.typesafe_classify;` | Set the typesafe.api-key job parameter or the TYPESAFE_API_KEY environment variable |

## Cel Functions

| Function | Description | Import     | Requirements |
|----------|-------------|------------|--------------|
| `cel_evaluate(Table input, Descriptor policy [, String output_type], Descriptor on_time)` | Process table function that evaluates the CEL policy of each row against the same row. The `policy` column holds a CEL expression that returns a boolean, or the type in the optional `output_type` argument, a string literal with a Flink type such as `'STRING'` or `'MAP<STRING, STRING>'`. Every other input column whose name is a CEL identifier is a CEL variable of the same name, typed from its Flink type during planning, so a policy that reads an unknown column or mixes types fails when it compiles. The function appends `cel_output` (the policy result, of the output type) and `cel_error` (why the policy failed to compile or evaluate). A failed policy gives a NULL `cel_output` and never fails the job. `on_time` is required if the input has an event-time attribute. For example, with the policy `temp > 80 && status == "ACTIVE"` in the column `policy`, `SELECT * FROM cel_evaluate(input => TABLE readings_with_policy, policy => DESCRIPTOR(policy))` appends `cel_output = true` for a reading with `temp = 90` and `status = 'ACTIVE'`. With `output_type => 'STRING'` and the policy `temp > 80 ? "too hot" : "ok"`, it appends `cel_output = 'too hot'`. See `stdlib/stdlib-cel/README.md` for the type mapping and the NULL rules. | `IMPORT stdlib.cel.cel_evaluate;` |  |
| `cel_check(String policy [, String variables_type [, String output_type]])` | Checks a CEL policy without evaluating it, and returns the compile error, or NULL when the policy is valid. A NULL policy returns NULL. `variables_type` is optional. It is a string literal with a Flink ROW type, whose fields are the policy variables, typed as in `cel_evaluate`. With `variables_type`, the function rejects a policy with a syntax error, an unknown column, a type mismatch or a result that does not have the output type. `output_type` is the same as in `cel_evaluate`, and the default is `'BOOLEAN'`. Use it where policies are submitted, so that a bad policy is rejected before it is in force. For example, `cel_check('tmp > 80', 'ROW<temp INT, status STRING>')` returns an error that contains `undeclared reference to 'tmp'`. Without `variables_type`, the function checks only that the policy is valid CEL. It then accepts a policy with an unknown column, a type mismatch or a non-boolean result, which fails on every row in `cel_evaluate`. Leave out `variables_type` only where the columns are not known when the policy is submitted. For example, `cel_check('temp >')` returns an error that contains `mismatched input '<EOF>'`, and `cel_check('tmp > 80')` returns NULL. | `IMPORT stdlib.cel.cel_check;` |  |
