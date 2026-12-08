# Contributing to the Pest and Disease Management service

The service estimates the risk of pest and disease outbreaks from the weather (the fuzzy risk engine and the older
rule-based risk index) and counts growing degree days. Farmers and advisers act on these numbers, so changes are kept
small, tested and easy to review, and must not change a result by accident.

## Where

Open issues and pull requests at `openagri-eu/OpenAgri-PestAndDiseaseManagement`, against `main`. Work from there is
passed on to the long-term copy at `agstack/OpenAgri-PestAndDiseaseManagement` through pull requests.

Please report security problems privately as described in [SECURITY.md](SECURITY.md), never in a public issue.
Everyone taking part is expected to follow the [code of conduct](CODE_OF_CONDUCT.md).

## Setting up

You need Python 3.11 (the version of the image) and, for psycopg2, the PostgreSQL client headers (`libpq-dev` on
Debian and Ubuntu).

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-test.txt ruff
```

The README explains the settings and how to run the service.

## Before you open a pull request

GitHub runs these checks on every push and pull request (`.github/workflows/tests.yml`); run them first, from the
repository root:

```bash
ruff check .
python -m pytest
```

- Add or change tests with the behaviour you change, in `tests/`. `pytest.ini` supplies dummy settings, and the tests
  replace the database, GateKeeper, the Weather service and Open-Meteo with fakes, so they need nothing running.
- A change to the risk engine (`app/utils/fuzzy_risk.py`) must keep the results of the risk models in `data/` the
  same unless the change is meant to alter them; compare the scores before and after over a few seasons of weather,
  and say in the pull request what changes and why.
- A model change needs its migration in `alembic/versions`, made with `alembic revision --autogenerate`.
- Keep settings in the environment (`app/core/config.py` reads them) and document a new one in the README.
- Write commit messages as one short line that says what changes and why.

## Licence

The service is licensed under the Apache License 2.0. By contributing you agree that your contribution is
licensed under the same terms.
