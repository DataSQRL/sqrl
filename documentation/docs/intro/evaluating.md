---
title: "Evaluating DataSQRL in Your Organization"
description: "For engineers who assess DataSQRL: how verification and review work, where your data goes, and a first small project that tests both."
---

# Evaluating DataSQRL in Your Organization

Someone asked you whether DataSQRL holds up, and how you would make it operational. This page shows what to check, where your data goes, and how to test it with a small project of your own.

DataSQRL makes one claim: agents build the pipeline, a compiler verifies it, and your people stay in control of it. You don't have to take that on trust. The SQRL language, the compiler, the validator, the simulator, the API server, and the core agent are [open source](https://github.com/DataSQRL/sqrl) under Apache 2.0, and they are all you need for this evaluation. DataSQRL Cloud is an optional commercial service.

There are three DataSQRL agents, and each one builds on the one before:

| Agent | What it is | Terms |
|---|---|---|
| **Core agent** | A coding agent with the DataSQRL harness and skills, and a blueprint you can [extend into your own agent](https://github.com/DataSQRL/sqrl/blob/main/agent/README.md#extend-the-core-agent) | Open source (Apache 2.0) |
| **Advanced agent** | Adds verifiers, judges, and implementation loops. You run it through the [DataSQRL plugin](getting-started#datasqrl-advanced-agent). | Free to use, not open source |
| **Pro agent** | Adds enterprise features | Commercial |

Whichever agent writes the SQL, the same open-source compiler and tests check it.

## How Verification and Review Work

The compiler and the tests check every change, you can add rules of your own, and then a person reviews it.

| Step | What it catches | Where to look |
|---|---|---|
| **Compile** | Types, keys, and schemas that don't match across systems, wrong or missing primary keys, changelogs treated as event streams, unbounded state | The compiler's messages and `build/pipeline_explain.txt` |
| **Test** | Wrong results, including those caused by late, out-of-order, or duplicate events, which are replayed at their original timestamps | The [test command](../compiler#test-command) and the snapshots in your project |
| **Your rules** | Violations of your own policies, such as a PII column exposed in an API or a source without a watermark | Your checks over `build/pipeline_explain.json`, run locally and in CI |
| **Your review** | A pipeline that is correct but does the wrong thing | The SQRL script and `build/pipeline_visual.html` |

[Compilation Output](../compilation-output) describes each file and what to validate with it.

**What the checks don't tell you.** They can't know whether your business logic is right. If "active customer" is defined the wrong way, the pipeline compiles, and a snapshot of the wrong result passes its test. Only a person who understands the pipeline catches that. This is why the whole pipeline is [SQL that fits in one review](/blog/p4-human-understanding-one-sql-file).

**Where approval happens.** The scripts, tests, and configuration are files in your repository, so approval stays in the pull request process you already have.

## Where Your Data Goes

- **The compiler, the tests, and local runs** execute in Docker on your machine. The compiler sends no usage data.
- **An agent** sends your prompts and the project files it reads, which can include sample data, to the model provider you choose. The core agent works with [several providers](getting-started#datasqrl-core-agent), including Amazon Bedrock, Azure OpenAI, and Google Vertex AI.
- **Without an agent**, no model is involved. You can write SQRL by hand and use the same compiler and tests.
- **The DataSQRL plugin** documents what it reads, writes, and sends in its [data handling page](https://github.com/DataSQRL/datasqrl-plugin/blob/main/DATA_HANDLING.md).
- **In production**, the compiled artifacts run on [infrastructure you operate](../deployment), on Kubernetes or managed cloud services.

Use synthetic or desensitized data for the evaluation. You don't need production data to find out whether the checks work.

## A First Small Project

1. **See the harness without an agent.** The [tutorial without an API key](getting-started-no-key) takes you through building, running, and testing a pipeline by hand.
2. **Pick a pipeline you know well.** One or two sources, one API, and a result you can check yourself. The [examples](examples) are a good starting point if you don't have one.
3. **Prepare difficult test data.** Include a late event, a duplicate, and a missing value.
4. **Let the core agent build it.** [Start the agent](getting-started#datasqrl-core-agent) and describe what you need. Read the SQL before you run it.
5. **Try to break it.** Change a column type in a source. Send events out of order. Write a rule that forbids a sensitive column in the API, then ask the agent to expose that column. Note what gets caught and what doesn't.
6. **Test the people, too.** Ask a colleague who wasn't involved to explain from the SQL alone what the pipeline does. If they can't, you aren't in control of it, whatever the tests say.

## What to Report Back

| Question | Where to find the answer |
|---|---|
| Can someone who didn't build the pipeline explain it? | Step 6 above |
| What did the checks catch, and what did they miss? | Step 5 above |
| Does it fit our stack? | [Configuration](../configuration), [Connectors](../connectors), and [Version Compatibility](../compatibility) |
| What would we have to operate ourselves? | [Deployment](../deployment) |
| What if we stop using it? | [FAQ on lock-in](faq#are-we-locked-in-what-if-we-stop-using-datasqrl) |
| When is it the wrong tool? | [How DataSQRL Compares](comparison) |

If a check missed something, [tell us](https://github.com/DataSQRL/sqrl/issues). Ask questions in [GitHub Discussions](https://github.com/DataSQRL/sqrl/discussions), and report security problems as described in the [security policy](https://github.com/DataSQRL/sqrl/blob/main/SECURITY.md).
