# Security

To report a vulnerability, write to hello@plainrivet.com. Please do not open a public issue for it, and do not
send real personal data or keys: made-up rows are enough to show a fault.

One person keeps seamjoin, so no reply time is promised. Fixes go into the newest version only.

## What counts

Anything that breaks what the [README](README.md) says, for example:

- a tool returns a field the question does not declare, or runs SQL that the model or a person's text supplied;
- seamjoin writes to HubSpot or to your own database;
- a key or a password appears in any output, or a person's data appears in an error message;
- one installation's rows reach another's database.

What seamjoin does not protect from by design is listed in the README under "What it does not protect from".

## A known defect in a dependency

A vulnerability scanner reports `orjson`: PYSEC-2026-4403, 4404, 4405 and 4406, with no fixed release on
22 December 2026. dlt, the library that loads the data, installs it. seamjoin makes dlt use `simplejson` instead, and
a test checks that a sync does not load `orjson`. If you use dlt in the same environment outside seamjoin, this does not
cover you.

`pip-audit` 2.10.1 found nothing else in the locked versions that day. To repeat it:

```sh
uv export --locked --no-emit-project --all-groups -o requirements.txt
uvx pip-audit@2.10.1 -r requirements.txt --require-hashes --disable-pip
```
