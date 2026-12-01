import React from 'react';
import Layout from '@theme/Layout';
import Head from '@docusaurus/Head';
import Link from '@docusaurus/Link';
import styles from './index.module.css';
import useBaseUrl from "@docusaurus/useBaseUrl";

import HomepageHeader, {HomepageHeaderProps} from '../components/HomepageHeader';
import CodeBlock from "@theme/CodeBlock";
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';

// Matches the rounded corners of the SVG diagrams. The images set their width and height so the
// browser reserves their space before they load, and scale with height: auto.
const roundedImage: React.CSSProperties = {borderRadius: '16px', height: 'auto'};


// Canonical copy from POSITIONING.md at the repository root: the one-sentence definition (used as the
// meta description), the tagline, and the line that defines "operational data" under the tagline
const definition = 'DataSQRL is an open-source harness for agentic data engineering on operational data: ' +
    'agents build real-time pipelines, data APIs, and data products; a compiler verifies them.';
const tagline = 'Agentic Data Engineering for Operational Data';
const pageTitle = `DataSQRL: ${tagline}`;

const comparisonLink = '/docs/intro/comparison';

const proofFacts: {text: React.ReactNode; link: string}[] = [
  {text: 'Apache 2.0 licensed', link: 'https://github.com/DataSQRL/sqrl/blob/main/LICENSE'},
  {text: 'Releases every few weeks', link: 'https://github.com/DataSQRL/sqrl/releases'},
  {text: <img src="https://img.shields.io/docker/pulls/datasqrl/cmd?label=Docker%20pulls"
              alt="Docker pulls of datasqrl/cmd" height={20} loading="lazy" style={{verticalAlign: 'middle'}}/>,
    link: 'https://hub.docker.com/r/datasqrl/cmd'},
];

const header: HomepageHeaderProps = {
  title: pageTitle,
  tagLine: tagline,
  text: <>Real-time pipelines, data APIs, and data products on Kafka, Flink, Postgres, and Iceberg.
    Built by your coding agent, verified by a compiler.</>,
  buttonLink: 'docs/intro/getting-started',
  buttonText: 'Start Building',
  secondaryButtonLink: 'https://github.com/DataSQRL/sqrl',
  secondaryButtonText: 'View on GitHub',
  footer: (
      <>
        <p>
          For teams building on Kafka, Flink, Postgres, and Iceberg who need data APIs and real-time
          pipelines. <Link to={comparisonLink}>Not sure it fits?</Link>
        </p>
        <ul className="clean-list" style={{display: 'flex', flexWrap: 'wrap', gap: '0.5rem 1.5rem', padding: 0}}>
          {proofFacts.map((f, i) => (
              <li key={i}><Link to={f.link}><strong>{f.text}</strong></Link></li>
          ))}
        </ul>
      </>
  ),
  // YouTube's privacy-enhanced mode, which sets no cookies until the visitor plays the video;
  // rel=0 limits the suggested videos to those of the DataSQRL channel
  youtubeURL: 'https://www.youtube-nocookie.com/embed/rGS7iZS44WE?rel=0',
  videoTitle: 'DataSQRL Overview: Your Coding Agent Builds a Tested, Deployable Pipeline',
};

interface Pillar {
  title: string;
  claim: string;
  text: string;
  link: string;
  linkText: string;
}

const pillars: Pillar[] = [
  {
    title: 'Human Control',
    claim: 'One SQL file your team can read.',
    text: 'Not thousands of lines of Python, dbt, YAML, and glue. The whole pipeline, ' +
        'from ingest to API, is expressed in SQL you can understand, run, and approve.',
    link: '/blog/p4-human-understanding-one-sql-file',
    linkText: 'Why verifiability is the bottleneck',
  },
  {
    title: 'Correctness',
    claim: 'A compiler instead of guesswork.',
    text: 'Deterministic generation removes errors at the seams between systems. Relational ' +
        'validation and event-time replay tests catch the bugs that code review misses.',
    link: '/blog/p1-broken-at-seams',
    linkText: 'Where coding agents break pipelines',
  },
  {
    title: 'Safety',
    claim: 'Guardrails you can inspect and extend.',
    text: 'Problems surface at compile time. Every compile writes out lineage, schemas, and the ' +
        'full data flow, so you can enforce your organization\'s policies automatically.',
    link: '/blog/p2-validator-relational-introspection',
    linkText: 'What deep introspection catches',
  },
];

interface UseCase {
  title: string;
  text: string;
  link?: string;
  linkText?: string;
}

const useCases: UseCase[] = [
  {title: 'Data APIs', text: 'GraphQL, REST, and MCP endpoints generated from SQL, with authentication and authorization built in.'},
  {title: 'Real-Time Pipelines', text: 'CDC, temporal joins, windowed aggregations, and deduplication on Flink and Kafka, with low-latency results for applications and AI agents.'},
  {title: 'Data Products', text: 'Curated, documented, and tested pipelines and data APIs, each built for one business need.'},
  {title: 'Batch ETL into Iceberg', text: 'The same SQL in batch mode, landing enriched data in Iceberg with views for Snowflake, Databricks, Athena, and DuckDB.'},
  {title: 'See It in Action', text: 'Browse data products for a retail bank and self-contained pipelines across finance, healthcare, IoT, logistics, and more.',
    link: '/docs/intro/examples', linkText: 'Explore the examples'},
];

function PillarCard({title, claim, text, link, linkText}: Pillar) {
  return (
      <div className="col col--4 margin-bottom--lg">
        <div className="card shadow--md" style={{height: '100%'}}>
          <div className="card__header">
            <h3 style={{marginBottom: '0.25rem'}}>{title}</h3>
            <strong>{claim}</strong>
          </div>
          <div className="card__body">
            <p>{text}</p>
          </div>
          <div className="card__footer">
            <Link to={link}>{linkText} →</Link>
          </div>
        </div>
      </div>
  );
}

function UseCaseCard({title, text, link, linkText}: UseCase) {
  const card = (
      <div className={link ? 'card shadow--md' : 'card'}
           style={{height: '100%', ...(link && {border: '2px solid var(--ifm-color-primary)'})}}>
        <div className="card__body">
          {/* h3 below the section's h2, at the h4 size of a card title */}
          <h3 style={{fontSize: 'var(--ifm-h4-font-size)'}}>{title}</h3>
          <p className="margin-bottom--none">{text}</p>
        </div>
        {link && (
            <div className="card__footer">
              <strong>{linkText} →</strong>
            </div>
        )}
      </div>
  );
  return (
      <div className="col margin-bottom--lg">
        {link
            ? <Link to={link} style={{color: 'inherit', textDecoration: 'none', display: 'block', height: '100%'}}>{card}</Link>
            : card}
      </div>
  );
}

export default function Home() {
  return (
      <Layout title={header.title} description={definition}>
        {/* Overrides the "title | DataSQRL" pattern so the brand appears once */}
        <Head>
          <title>{pageTitle}</title>
          <meta property="og:title" content={pageTitle}/>
        </Head>
        <HomepageHeader {...header} />
        <main>
          <section className={styles.content}>
            <div className="container">

              {/* ---------- The problem ---------- */}
              <div className="row margin-top--lg margin-bottom--xl">
                <div className="col col--10 col--offset-1 text--center">
                  <h2>Agents write data code faster than humans can verify it</h2>
                  <p className="hero__subtitle">
                    Writing code is no longer the bottleneck for data teams. Trusting and managing it is.<br />
                    General-purpose coding agents solve data engineering tasks with dozens of files in multiple languages.
                    The results look plausible but contain subtle bugs and misalignments that are hard to spot.
                    In operational systems that code feeds live applications, so errors reach customers before
                    anyone reviews them.
                  </p>
                  <img src={useBaseUrl("/img/diagrams/agentic/control_comparison.svg")}
                       width={960} height={400} loading="lazy" decoding="async"
                       alt="A coding agent on its own produces dozens of files; with the DataSQRL harness it produces one readable SQL file that the compiler turns into every deployment asset"
                       style={{maxWidth: '900px', width: '100%', height: 'auto'}}/>
                </div>
              </div>

              {/* ---------- Three pillars ---------- */}
              <div className="row margin-bottom--md">
                <div className="col text--center">
                  <h2>Automate operational data engineering without giving up control</h2>
                </div>
              </div>
              <div className="row margin-bottom--xl">
                {pillars.map((p) => <PillarCard key={p.title} {...p} />)}
              </div>

              {/* ---------- 1. Human control ---------- */}
              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6">
                  <CodeBlock language="sql" title="banking.sqrl">
                    {`IMPORT banking_data.*;

-- Latest version of each account from the CDC stream
Accounts := DISTINCT AccountsCDC ON account_id ORDER BY update_time DESC;

-- Enrich transactions with the account as of transaction time
SpendingTransactions :=
    SELECT t.*, h.name AS creditor_name, h.type AS creditor_type
    FROM Transactions t
      JOIN Accounts FOR SYSTEM_TIME AS OF t.tx_time a
        ON t.credit_account_id = a.account_id
      JOIN AccountHolders FOR SYSTEM_TIME AS OF t.tx_time h
        ON a.holder_id = h.holder_id;

/** Spending transactions for the authenticated account
    within [from_time, to_time). Exposed via GraphQL, REST, and MCP. */
SpendingTransactionsByTime(
  account_id STRING NOT NULL METADATA FROM 'auth.accountId',
  from_time TIMESTAMP NOT NULL,
  to_time TIMESTAMP NOT NULL
) :=
    SELECT * FROM SpendingTransactions
    WHERE debit_account_id = :account_id
      AND :from_time <= tx_time AND :to_time > tx_time
    ORDER BY tx_time DESC;`}
                  </CodeBlock>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Human Control: Review the Logic, Not the Plumbing</h2>
                  <p className="hero__subtitle">
                    The agent's output is declarative SQL covering ingestion,
                    transformation, storage, and a secure MCP/REST/GraphQL endpoint.
                    Easy to understand, review, and argue about.
                  </p>
                  <p className="hero__subtitle">
                    Aggregations, units, filters, and joins sit on one screen.
                    One command runs the whole pipeline locally, API included,
                    so you can inspect real results and experiment quickly.
                  </p>
                </div>
              </div>

              {/* ---------- 2. Correctness: compiler ---------- */}
              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6 text--center">
                  <img src={useBaseUrl("/img/diagrams/agentic/complete_framework_clean.svg")}
                       width={960} height={500} loading="lazy" decoding="async"
                       alt="DataSQRL compiles one logical model into assets for every engine"
                       style={roundedImage}/>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Correctness: Deterministic Where It Matters</h2>
                  <p className="hero__subtitle">
                    Language models are probabilistic. Mapping types, keys, schemas, and connectors
                    across Flink, Kafka, Postgres, Iceberg, and the API layer requires strict
                    rule-following that's better handled by a compiler.
                  </p>
                  <p className="hero__subtitle">
                    Every deployment asset is generated from one logical model, so the systems cannot
                    disagree.
                  </p>
                </div>
              </div>

              {/* ---------- 2b. Correctness: event-time testing ---------- */}
              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6">
                  <CodeBlock language="sql" title="tests">
                    {`-- Snapshot test, replayed at original event timestamps
/*+ test */
SpendingByHolderTest :=
    SELECT creditor_name, COUNT(*) AS tx_count, SUM(amount) AS total
    FROM SpendingTransactions
    GROUP BY creditor_name ORDER BY creditor_name;

-- Assert that every transaction was enriched with its creditor
/*+ test(no_rows) */
NoUnenrichedTransactions :=
    SELECT * FROM SpendingTransactions WHERE creditor_name IS NULL;`}
                  </CodeBlock>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Correctness: Test the Pipeline in Motion</h2>
                  <p className="hero__subtitle">
                    Static test fixtures miss the bugs that only appear over time. The simulator runs
                    the real deployment artifacts and replays events at their original timestamps.
                  </p>
                  <p className="hero__subtitle">
                    Late and out-of-order data, races between streams, idle sources, updates, and
                    deletes become deterministic tests.
                  </p>
                  <p className="hero__subtitle">
                    Late events, duplicates, and races between streams do not exist in a batch model,
                    and they are where operational pipelines fail.
                  </p>
                  <Link to="/blog/p3-testing-framework">
                    Why standard integration tests fall short →
                  </Link>
                </div>
              </div>

              {/* ---------- 3. Safety ---------- */}
              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6">
                  <CodeBlock language="text" title="build/pipeline_explain.txt">
                    {`=== CustomerTransaction
Type:   stream
Stage:  flink
Inputs: _CardAssignment, _Merchant, sources.Transaction
Annotations:
 - stream-root: Transaction
Primary Key: transactionId, time
Timestamp  : time
Schema:
 - transactionId: BIGINT NOT NULL
 - cardNo: VARCHAR NOT NULL
 - time: TIMESTAMP_LTZ(3) *ROWTIME* NOT NULL
 - amount: DOUBLE NOT NULL
 - merchantName: VARCHAR NOT NULL
 - customerId: BIGINT NOT NULL`}
                  </CodeBlock>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Safety: Every Pipeline Is Fully Inspectable</h2>
                  <p className="hero__subtitle">
                    Each compile
                    writes out the complete data flow: table types, inferred keys, timestamps,
                    schemas, engine assignments, and every deployment asset.
                  </p>
                  <p className="hero__subtitle">
                    Use these artifacts for lineage, impact analysis, and audit. Add custom rules
                    that enforce your policies on PII, naming, retention, or residency for every
                    pipeline the agent builds.
                  </p>
                </div>
              </div>

              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6 text--center">
                  {/* WebP version generated by scripts/optimize-images.mjs */}
                  <img src={useBaseUrl("/img/screenshots/banking_dag_expanded.webp")}
                       width={1181} height={686} loading="lazy" decoding="async"
                       alt="DataSQRL data flow DAG with full lineage"
                       style={roundedImage}/>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Safety: Guardrails by Construction</h2>
                  <p className="hero__subtitle">
                    The compiler rejects invalid engine assignments, capability mismatches, and
                    inconsistent data flows before anything is deployed.
                  </p>
                  <p className="hero__subtitle">
                    API endpoints use parameterized queries, and authorization is bound to JWT
                    claims in the SQL itself. Agent-built endpoints get these protections from the
                    compiler, not from a prompt.
                  </p>
                </div>
              </div>

              {/* ---------- Your harness ---------- */}
              <div className="row margin-bottom--lg margin-top--xl">
                <div className="col col--10 col--offset-1 text--center">
                  <h2>Your Harness, Your Organization</h2>
                  <p className="hero__subtitle">
                    Every data organization has its own conventions,
                    domain vocabulary, compliance requirements,
                    and target infrastructure. DataSQRL is a harness you use
                    to build an agent that honors those.
                  </p>
                </div>
              </div>
              <div className="row margin-bottom--xl">
                <div className="col col--6">
                  <table className={styles.table}>
                    <tbody>
                    <tr><td><strong>Skills</strong></td><td>How your team gathers requirements, plans, implements, tests, and deploys, plus domain and catalog knowledge</td></tr>
                    <tr><td><strong>Validators &amp; policies</strong></td><td>Custom rules for governance, security, and data quality</td></tr>
                    <tr><td><strong>Functions &amp; connectors</strong></td><td>Your UDFs, sources, sinks, and formats</td></tr>
                    <tr><td><strong>Engines &amp; deployment</strong></td><td>Flink, Kafka, Postgres, Iceberg on Docker, Kubernetes, or cloud</td></tr>
                    <tr><td><strong>Coding agent</strong></td><td>Claude Code, Codex, OpenCode, Pi, etc: your choice</td></tr>
                    </tbody>
                  </table>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <CodeBlock language="sh">
                    {`# The agent's inner loop, driven by the harness
# 1. Validate and explain the data flow
docker run --rm -v $PWD:/workspace \\
    datasqrl/cmd compile package.json
# 2. Event-time replay tests
docker run --rm -v $PWD:/workspace \\
    datasqrl/cmd test test-package.json
# 3. Deployment assets for K8s or cloud
ls build/deploy/plan`}
                  </CodeBlock>
                </div>
              </div>

              {/* ---------- Use cases ---------- */}
              <div className="row margin-bottom--md margin-top--lg">
                <div className="col text--center">
                  <h2>What a DataSQRL Agent Builds</h2>
                </div>
              </div>
              <div className="row margin-bottom--md">
                {useCases.map((u) => <UseCaseCard key={u.title} {...u} />)}
              </div>
              <div className="row margin-bottom--xl">
                <div className="col text--center">
                  <p>
                    <strong>Not built for:</strong> dbt models on a schedule inside a warehouse.{' '}
                    <Link to={comparisonLink}>See how DataSQRL compares →</Link>
                  </p>
                  <p>
                    <Link to="/blog/operational-data-engineering">
                      Why operational data engineering is not analytics engineering →
                    </Link>
                  </p>
                </div>
              </div>

              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6 text--center">
                  {/* WebP version generated by scripts/optimize-images.mjs */}
                  <img src={useBaseUrl("/img/screenshots/open_source_technologies.webp")}
                       width={500} height={500} loading="lazy" decoding="async"
                       alt="DataSQRL compiles to open-source technologies"
                       style={{...roundedImage, height: '250px', width: 'auto'}}/>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Runs on Infrastructure You Own</h2>
                  <p className="hero__subtitle">
                    DataSQRL compiles to Flink, Kafka, Postgres, and Iceberg and deploys to Docker,
                    Kubernetes, or managed cloud services. There is no proprietary runtime, and the
                    harness is open source.
                  </p>
                  <p className="hero__subtitle">
                    If Kafka is already in your stack, DataSQRL fits on top of it.
                  </p>
                </div>
              </div>

              {/* ---------- Getting started ---------- */}
              <div className="row margin-bottom--xl margin-top--lg">
                <div className="col col--6">
                  <p>
                    All you need is <Link to="https://www.docker.com/products/docker-desktop/">Docker</Link>{' '}
                    and an API key from your LLM provider. Run the DataSQRL agent in your project folder:
                  </p>
                  <Tabs groupId="os">
                    <TabItem value="macOS" label="macOS" default>
                      <CodeBlock language="bash">
                        {`docker run -e ANTHROPIC_API_KEY -it --rm \\
  --detach-keys="ctrl-],ctrl-]" -e TERM -e COLORTERM \\
  -v "$PWD":/workspace -w /workspace datasqrl/core-agent`}
                      </CodeBlock>
                    </TabItem>
                    <TabItem value="windows" label="Windows">
                      <CodeBlock language="powershell">
                        {`docker run -e ANTHROPIC_API_KEY -it --rm \`
  --detach-keys="ctrl-],ctrl-]" -e TERM -e COLORTERM \`
  -v "\${PWD}:/workspace" -w /workspace datasqrl/core-agent`}
                      </CodeBlock>
                    </TabItem>
                    <TabItem value="linux" label="Linux">
                      <CodeBlock language="bash">
                        {`docker run -e ANTHROPIC_API_KEY -it --rm \\
  --detach-keys="ctrl-],ctrl-]" -e TERM -e COLORTERM \\
  -v "$PWD":/workspace -w /workspace datasqrl/core-agent`}
                      </CodeBlock>
                    </TabItem>
                  </Tabs>
                  <p>
                    Using OpenAI, Bedrock, Azure, or Vertex AI? Swap in that provider&apos;s
                    environment variables, as shown in
                    the <Link to="/docs/intro/getting-started">getting started guide</Link>.
                  </p>
                </div>
                <div className="col col--5 col--offset-1 text--left">
                  <h2>Getting Started</h2>
                  <p className="hero__subtitle">
                    The DataSQRL core agent wraps the Pi coding agent with the DataSQRL harness and skills. Once
                    it is running, tell it what you need in plain English:
                  </p>
                  <blockquote>
                    Build a pipeline that ingests order confirmations that have an id, timestamp, customerid,
                    and nested list of items with productid, quantity, and total amount through an API and
                    serves hourly revenue per product as well as a total count per product.
                  </blockquote>
                  <p>
                    You get SQL scripts with tests that you can read, run, and verify.
                  </p>
                  <p>
                    Want verifiers, judges, and implementation loops? Run the advanced agent from Claude
                    Code, Codex, Cursor, or GitHub Copilot with the <Link to="https://github.com/DataSQRL/datasqrl-plugin">DataSQRL
                    plugin</Link>.
                  </p>
                  <Link className="button button--primary button--lg margin-right--sm margin-bottom--sm"
                        to="/docs/intro/getting-started">Getting Started Guide</Link>
                  <Link className="button button--secondary button--lg margin-bottom--sm"
                        to="https://github.com/DataSQRL/datasqrl-plugin">Plugin Docs</Link>
                </div>
              </div>

            </div>
          </section>
        </main>
      </Layout>
  );
}
