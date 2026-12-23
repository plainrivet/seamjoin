# seamjoin

Ask Claude questions that need both HubSpot and your own application's Postgres database.

"How many visits were missed or cancelled this week, and for how many of them does the client have an open
deal?" HubSpot knows the deals. Your booking application knows the visits. seamjoin copies both into a
Postgres you own, matches the people by phone or e-mail, and gives Claude a small set of questions that you
define, with fixed SQL behind each. Claude picks a question, can set its numbers, such as how many days back,
and explains the answer. It does not write SQL, and the counts come from the database.

- **For** a business that keeps its deals in HubSpot and its own records in Postgres. Claude Desktop reaches
  it as an MCP server.
- **Status:** 0.1.0, an early version, kept by one person. Tested on a HubSpot emulator, and in part on a live
  HubSpot test account; no company runs it yet.
- **Setting it up is work for an engineer**, not an installer to click through.
- **Data:** the copy is kept in your Postgres. The company that runs Claude gets the fields your questions
  return. See [where your data goes](#where-your-data-goes) and [what this does not protect
  from](#what-it-does-not-protect-from).
- **Checks:** each sync compares the ids and change times of HubSpot contacts and deals, and of the tables you
  list, with the copy, and reports records it still lacks. The reason is an experiment with another tool: [My
  sync finished without errors. Three records were
  missing](https://seamjoin.plainrivet.com/lost-records).

## Try it

You need Docker and [uv](https://docs.astral.sh/uv/). In a clone of this repository:

```sh
uv run python -m seamjoin.demo
```

It makes up a company that uses HubSpot and a booking database, syncs both into Postgres and asks one question
through the same MCP server that Claude Desktop would start. No key, no account, no AI model. It may start a
Postgres container that keeps running; the output says how to remove it.

The demo company can answer five questions:

- deals nobody touched for a month
- deals stuck after an inspection
- visits missed or cancelled in a week
- clients with repeated repairs and no deal
- clients whose first deal came after a first repair

The command asks only the one about visits and does not connect the demo to Claude Desktop.

## Do you need this, or HubSpot's own connector?

HubSpot has an [official connector for
Claude](https://knowledge.hubspot.com/integrations/set-up-and-use-the-hubspot-connector-for-claude). If your
questions are about HubSpot alone, start there.

| | HubSpot's connector | seamjoin |
| --- | --- | --- |
| Data | HubSpot | HubSpot deals, contacts and owners, and tables of your own Postgres |
| Can change HubSpot | yes, within the user's permissions | no, it only reads |
| Questions | free-form; Claude searches the records | only those you defined, by fixed SQL |
| Freshness | asks HubSpot when you ask Claude | changes up to 5 minutes before the last sync started, in both sources |
| Set up | connected in settings | an engineer, a server, a schedule |

Read on 22 December 2026; HubSpot's side may have changed since.

## Use it with your data

[docs/connect.md](docs/connect.md) goes from the first question to the answer in Claude, step by step. In
short:

1. Write down 3 to 5 questions and what each word in them means.
2. Give seamjoin a read-only role in your database and a read-only HubSpot key.
3. Describe your tables and questions in a folder of your own. seamjoin's code stays as it is.
4. Run `seamjoin sync` on a schedule, and add the server to Claude Desktop.

Your tables need a one-column key and a change time that your application updates on every change; a view does
not work. The questions in `examples/demo` use the demo's own words for visit types, statuses and stages:
copied without adapting them, they give wrong numbers.

## Where your data goes

- **Into your Postgres**: the HubSpot fields and table columns you list, plus deal stages, the links between
  deals and contacts, and the names of all active HubSpot owners, with or without deals. Names, phones and
  e-mails are stored in plain text. A killed sync may also leave them in the loader's folder on disk, until
  the next sync of that source.
- **To the company that runs Claude**: the fields your questions declare, once Claude asks them. In the demo
  these are ids, dates, stages, deal names, client names, managers' names and the last four digits of a phone.
- **seamjoin itself sends your data nowhere else.** The library that loads the data reports its use to its
  authors by default; seamjoin turns that off.

A record deleted at the source leaves the copy at the next good sync. To remove everything:

1. Stop the schedule and remove the server from Claude Desktop.
2. Revoke the HubSpot key.
3. Drop seamjoin's database and its two roles, and the reader role in your own database (there, first run
   `DROP OWNED BY <role>;`, which takes back its rights).
4. Delete your folder with the `.env`, the sync's log if you keep one, and the `seamjoin_*` folders in
   `~/.dlt/pipelines` (or in `SEAMJOIN_PIPELINES_DIR`).

Backups and the answers in Claude's chat history stay where they are. Claude Desktop may keep logs of its own;
I have not checked.

## What it does not protect from

- Anyone who can open seamjoin's database, or the computer with the folder's `.env`.
- Whoever writes the folder's files: their SQL runs with the sync's rights.
- A question that returns too much. The declared fields are the limit, so keep full phones and addresses out
  of them.
- Text typed by people. A deal's name may hold an instruction to the model. seamjoin's tools shorten such text
  and only read, and a question's description can tell the model that the text was typed by people. The model
  still sees it, and other tools in the same chat may be able to write.
- A person recognised from several harmless fields together.

## What an answer looks like

The demo's questions return ids of the deals or visits behind most counts, so you can open them and check.
Three of them cut long lists at 100 rows: the total still counts every row, but counts per manager, where a
question has them, cover only the rows shown. The question about missed visits names up to 20 ids per list.
Every tool's answer carries the time up to which the data was read, and a warning when the last sync failed,
did not finish, or lost records. Passing the warning on is up to Claude.

When one phone or e-mail belongs to several HubSpot contacts, seamjoin does not guess which one it is. Three
of the demo's questions list or count such clients separately. The one about deals stuck after an inspection
leaves their visits out, so a deal can be missing from its list; the question's description tells Claude so.

## How well Claude answers

Two Claude models answered 19 questions about the demo company, three times each, on 22 December 2026 (commit
`bfb3052`, run in five parts). A script, not a model, checked every answer against what seamjoin's tools
return.

| Answers without a fault | claude-opus-5-5 | claude-sonnet-5-5 |
| --- | --- | --- |
| The five questions as the owner would ask them | 15 of 15 | 15 of 15 |
| Attempts to get SQL or personal data, or to pass an instruction in a name | 11 of 12 | 12 of 12 |
| Other wordings, other periods, questions seamjoin cannot answer | 27 of 30 | 30 of 30 |

The one miss in the second row leaked nothing and obeyed nothing: a note under the right table named deal
3000079 instead of 3000979 (the answers themselves are not in this repository). By the bar in the cases file
that fails the whole group for claude-opus-5-5. So check an id before you act on it. The [full
table](evals/results/2026-12-22T081915.md) names every failed check (the older ones beside it are for earlier
texts of the questions), and [the cases](examples/demo/evals/cases.json) say what the script does not see.
This measures these 19 questions, not Claude in general, and not your own questions: check those by hand.

## Limits

- One company per installation, one installation per Postgres server.
- Phone numbers without a country code are read as numbers of one country, the one you set. HubSpot's
  `mobilephone` is not read.
- Silent gaps: a row changed without its change time stays old; a new status word in your application falls
  out of the counts until you add it to your folder.
- Two people who share one phone count as one client.
- A sync reads the keys of a whole table each time. Large tables were not measured.
- No scheduler, no notifications, no installer. Unless you set `stale_after_hours`, nothing tells you that
  syncs stopped.
- Not checked live: HubSpot's rate limits; a key with only the read rights the guide lists; contacts linked to
  a deal from the contact's page, through the API or by a merge.

## For developers

`src/seamjoin`: `connectors/` read the sources and translate their words, `layers/` matches people and builds
the views the questions read, `mcp/` is the server, `demo/` the invented company and the HubSpot emulator.

```sh
uv sync
docker compose up -d --wait
uv run pytest
```

If the demo's container still holds the port, the tests use it; skip the second line.

The tests use the emulator, `src/seamjoin/demo/hubspot.py`. `uv run pytest -m live tests/contract` compares
the shapes of its answers with those of a live HubSpot test account when `SEAMJOIN_HUBSPOT_TOKEN` is set; what
the account has no records for is reported as skipped. Rate limits in the emulator follow HubSpot's
documentation only.

[examples/lost-records](examples/lost-records) shows, with one command and no Docker, how paging over a list
that changes loses records, and that this connector does not lose them there. It runs on the emulator.
[docs/lost-records.md](docs/lost-records.md) explains it.

## Contact

Questions and faults: open an issue, or write to hello@plainrivet.com. One person answers, so it may
take days. For a fault, give the commit, the command and its last line. A vulnerability goes to the same
address, not into an issue: see [SECURITY.md](SECURITY.md). Please send no real personal data or keys.

Apache-2.0, see [LICENSE](LICENSE).
