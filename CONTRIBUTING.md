# Updating the project

Start with a concrete reporting question. Give a delivery ID or a dollar amount when it makes the decision easier to follow. Explain the trade-off once in the architecture notes and keep the code comment close to the expression it explains.

When a business rule changes, update the requirements, scenario and independent expected values together. Preserve source and flow names unless the change includes a migration plan. Keep setup writes in the notebooks.

Run `python tests/rehearse.py` after installing the development requirements. For changes to the Spark pipeline, also run the affected scenarios on Databricks in a fresh schema. Describe which checks ran locally and which ran in the workspace.

Publish only synthetic payloads and anonymized observations. Keep workspace identifiers, credentials, raw query profiles and notebook output out of commits.
