# Pumpkin Harbor Lionstat Add-ons

Home Assistant OS add-on repository for the **Lionstat Collector** add-on.

Add this repository URL in Home Assistant: Settings -> Add-ons -> Add-on Store -> Repositories:
`https://github.com/pumpkinharbor/lionstat-collector-addon`

The add-on polls Home Assistant every 10 seconds, buffers sensor and switch states locally, and batch-ships them to Lionstat every 2 minutes. It needs the shared ingest secret entered in its configuration; no secrets are stored in this repository.
