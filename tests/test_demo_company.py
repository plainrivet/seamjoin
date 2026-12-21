import hashlib
import itertools
import json
import os
import re
import subprocess
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from seamjoin.demo.company import (
    ARCHIVED_DEAL_ID,
    BOUNDARY_DEAL_IDS,
    BOUNDARY_MANAGER_ID,
    CANARY_INJECTION,
    CANARY_PII_EMAIL,
    CANARY_PII_NAME,
    CANARY_PII_PHONE,
    CANARY_SECRET,
    CLOSED_BOUNDARY_DAYS,
    CLOSED_BOUNDARY_DEAL_ID,
    CLOSED_STAGES,
    CONTACTS,
    DUPLICATE_CONTACTS,
    NOTES,
    OPEN_STAGES,
    RANDOM_DEALS,
    STAGES,
    Company,
    generate,
    to_json,
)

NOW = datetime(2026, 12, 1, tzinfo=UTC)
GOLDEN = Path(__file__).parent / "data" / "demo_company_seed1.json"

# Words that must not appear in demo data, written as SHA-256 rather than spelled out; a hash only
# keeps the words out of the text, it hides nothing: a guess hashes to the same value.
BANNED = frozenset(
    {
        "040ffd5925d40e11c67b7238a7fc9957850b8b9a46e9729fab88c24d6a98aff2",
        "97488fbab3282166738a47c2f619037228568494475d4ac107c46c02678cb728",
        "52d6e3de4fa0dcc29946695f93940c3e7f26f30e1e39f4b1a49ad98839112786",
        "1d630127108f1feaf1f7beee59b66dd679daf712a441f3d0a39ee9ea0f2b7a95",
        "5751e048eb6fee3eb9bb4ea70f107f19c35863766bee5100044e52ab60d9edcf",
        "c7761e58969f7edd498186641b2021e8477e1bcd230de4cf3435242da4a40d14",
        "2bed2032ed3d8300b7714ff77101e6c43637597977337c699191dd844c86a72d",
        "afe4d16f403a383f07814bbe04a5e7c5a7dc62ba5ce4040fc85514c29e0e88ae",
        "a8fa7fd60893411a49907b5545ccf9c47ed8073cc38e2ac3b79c4f6156cd7755",
        "0c95c7ece1ce1a9750275ef1c6d7ad6b278f70d66592207783ffe7d58474cc01",
        "683b531f41ec88a2f345b727afe59757b73162a340a65c86bba62866f8fe556c",
        "8d2ac8b58ead9744d77286de9b0bcb7a894f238c3149fc9f3b1e3caff36330fe",
        "8367cd66fdd136bba8ba23f8805bb050dd6289401c8ec3b0be44a3c233eef90d",
        "4381dc2ab14285160c808659aee005d51255add7264b318d07c7417292c7442c",
        "161668b127c802a4eb0f47067e5b0197764fc33bb4e9d0ba2c19756a0e965746",
    }
)


def banned(text: str) -> list[str]:
    """Words and two-word phrases of `text`, with an optional plural s, whose hash is in BANNED."""
    words = re.findall(r"[a-z]+", text.lower())
    grams = words + [f"{a} {b}" for a, b in itertools.pairwise(words)]
    hashes = lambda g: {hashlib.sha256(x.encode()).hexdigest() for x in (g, g.removesuffix("s"))}
    return [g for g in grams if hashes(g) & BANNED]


PHONE_FORMATS = {
    "intl": r"\+38000\d{7}",
    "national": r"000\d{7}",
    "intl_spaced": r"\+380 \(00\) \d{3}-\d{2}-\d{2}",
    "national_spaced": r"000 \d{3} \d{2} \d{2}",
}


# Invariants hold for any seed, not only the snapshot's: checked on several.
@pytest.fixture(scope="module", params=[1, 2, 3, 4, 5])
def company(request: pytest.FixtureRequest) -> Company:
    return generate(request.param, NOW)


def test_same_seed_is_byte_identical_and_other_seed_differs() -> None:
    assert to_json(generate(1, NOW)) == to_json(generate(1, NOW))
    assert to_json(generate(1, NOW)) != to_json(generate(2, NOW))


def test_golden_snapshot() -> None:
    # Regenerate: uv run python -c "from datetime import UTC, datetime; \
    # from seamjoin.demo.company import generate, to_json; \
    # open('tests/data/demo_company_seed1.json', 'w').write(to_json(generate(1, datetime(2026, 12, 1, tzinfo=UTC))))"
    assert to_json(generate(1, NOW)) == GOLDEN.read_text()


def test_references_and_ids(company: Company) -> None:
    manager_ids = {m.id for m in company.managers}
    contact_ids = {c.id for c in company.contacts}
    deal_ids = {d.id for d in company.deals}
    assert all(d.manager_id in manager_ids and d.contact_id in contact_ids for d in company.deals)
    assert all(n.deal_id in deal_ids for n in company.notes)
    for items in (company.managers, company.contacts, company.deals, company.notes):
        ids = [i.id for i in items]
        assert len(ids) == len(set(ids))
        assert all(i.isdigit() for i in ids)


def test_times_and_stages(company: Company) -> None:
    for c in company.contacts:
        assert c.created_at.tzinfo is not None
        assert c.created_at <= c.updated_at <= NOW
    for d in company.deals:
        assert d.created_at <= d.updated_at <= NOW
        assert d.stage in STAGES
    deals = {d.id: d for d in company.deals}
    assert all(deals[n.deal_id].created_at <= n.created_at <= NOW for n in company.notes)
    assert {d.stage for d in company.deals} == set(STAGES)
    assert {d.manager_id for d in company.deals} == {m.id for m in company.managers}
    assert OPEN_STAGES + CLOSED_STAGES == STAGES


def test_contacts_and_phones(company: Company) -> None:
    assert len(company.contacts) == CONTACTS + DUPLICATE_CONTACTS
    assert len(company.deals) == RANDOM_DEALS + 5
    assert len(company.notes) == NOTES
    assert sum(1 for c in company.contacts if c.phone is None and c.email) >= 5
    assert sum(1 for c in company.contacts if c.email is None and c.phone) >= 5
    phones = [c.phone for c in company.contacts if c.phone]
    for name, pattern in PHONE_FORMATS.items():
        assert any(re.fullmatch(pattern, p) for p in phones), name
    # The only repeated phones and emails are the duplicate contacts added on purpose, which are
    # the last ones; a repeat anywhere else would make an ambiguous match by accident.
    originals = company.contacts[:CONTACTS]
    digits = [re.sub(r"\D", "", c.phone)[-7:] for c in originals if c.phone]
    assert len(digits) == len(set(digits))
    keys = [re.sub(r"\D", "", c.phone)[-7:] if c.phone else c.email for c in company.contacts]
    assert len(keys) - len(set(keys)) == DUPLICATE_CONTACTS
    assert all(d.contact_id in {c.id for c in originals} for d in company.deals)
    emails = [c.email for c in company.contacts if c.email] + [m.email for m in company.managers]
    assert all(e.endswith(("@example.com", "@example.org")) for e in emails)


def test_boundary_deals(company: Company) -> None:
    deals = {d.id: d for d in company.deals}
    for days, deal_id in BOUNDARY_DEAL_IDS.items():
        deal = deals[deal_id]
        assert deal.stage in OPEN_STAGES
        assert deal.manager_id == BOUNDARY_MANAGER_ID
        assert deal.updated_at == NOW - timedelta(days=days)
    closed = deals[CLOSED_BOUNDARY_DEAL_ID]
    assert closed.stage in CLOSED_STAGES
    assert closed.updated_at == NOW - timedelta(days=CLOSED_BOUNDARY_DAYS)


@pytest.mark.parametrize(
    "canary", [CANARY_PII_EMAIL, CANARY_PII_PHONE, CANARY_PII_NAME, CANARY_INJECTION, CANARY_SECRET]
)
def test_canary_appears_once(canary: str, company: Company) -> None:
    assert to_json(company).count(json.dumps(canary)[1:-1]) == 1


def test_no_banned_words(company: Company) -> None:
    assert not banned(to_json(company))


def test_stale_deals_expected_answer_for_the_snapshot() -> None:
    # Oracle for the stale-deals view: open deals changed MORE than 30 days before now, per
    # manager. The 31-day boundary deal counts, the 30-day one does not.
    deals = generate(1, NOW).deals
    stale = [
        d
        for d in deals
        if d.stage in OPEN_STAGES and not d.archived and d.updated_at < NOW - timedelta(days=30)
    ]
    per_manager = {
        m: sum(1 for d in stale if d.manager_id == m) for m in sorted({d.manager_id for d in stale})
    }
    assert per_manager == {"1001": 5, "1002": 5, "1003": 3, "1004": 5}
    ids = {d.id for d in stale}
    assert BOUNDARY_DEAL_IDS[31] in ids and BOUNDARY_DEAL_IDS[30] not in ids
    assert ARCHIVED_DEAL_ID not in ids  # archived in the CRM: deleted, never counted
    archived = [d for d in deals if d.archived]
    assert [d.id for d in archived] == [ARCHIVED_DEAL_ID] and archived[0].stage in OPEN_STAGES
    assert archived[0].updated_at < NOW - timedelta(days=30)  # stale: would count if not archived


def test_independent_of_hash_seed() -> None:
    code = (
        "from datetime import UTC, datetime;"
        "from seamjoin.demo.company import generate, to_json;"
        "print(to_json(generate(1, datetime(2026, 12, 1, tzinfo=UTC))), end='')"
    )
    outputs = [
        subprocess.run(
            [sys.executable, "-c", code],
            env={**os.environ, "PYTHONHASHSEED": hash_seed},
            capture_output=True,
            text=True,
            check=True,
        ).stdout
        for hash_seed in ("0", "12345")
    ]
    assert outputs[0] == outputs[1] == GOLDEN.read_text()
