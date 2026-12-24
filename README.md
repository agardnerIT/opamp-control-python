# opamp-control-python

See more OpAMP projects on the [Awesome OpAMP list](https://github.com/agardnerit/awesome-opamp)

## Default Rules

Sampling rules are [set as default](https://github.com/agardnerIT/opamp-control-python/blob/main/opamp_link.py#L40-L55) to:

* Sample (keep) 1% of big checkout calls (value >= 10,000) (ie. `order.value_usd` >= `10000`)
* Sample (keep) 1% of small checkout calls (value < 10,000) (ie. `order.value_usd` < `10000`)
* Sample (keep) 1% of checkouts from VIP customers (ie. `user.tier` == `vip`)
* Sample (keep) 1% of refunds (`/admin/refund`)
* Sample (keep) 1% of `/search` traffic

## Quick Start

### Setup Virtual Environment

Setup the Virtual Environment and install required packages:

```
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 1. Start Telemetry Backend

Available on `http://localhost:4319`
```
python receiver.py
```

### 2. Start OpAMP server / control layer

Available on `http://localhost:7777`

```
python sampler-control.py
```

### 3. Start Telemetry Generator

Headless service, nothing to see in a browser.

```
python app.py
```

* Sends telemetry to `http://localhost:4319`
* Connects to control server on `http://localhost:7777`
* Generates telemetry (spans and logs) for HTTP routes

## How to use

When the stack is running, visit `http://localhost:4319` and see the rate of arrival of spans. Scroll down to see which logs are being captured (notice no `DEBUG` logs are being captured).

Go to `http://localhost:7777` and adjust the thresholds then send the config to the agent. Watch the telemetry climb in both `:7777` and `:4319`.

Once you've captured enough `DEBUG` logs and other telemetry, return to `localhost:7777` and click `Reset to Defaults` and watch the telemetry capture drop back to "production" levels.

