"""The connector's configuration for run.sh: config.py TEMPLATE NAME [SETTING=VALUE...]."""
import json
import sys

template, name, *settings = sys.argv[1:]
doc = json.loads(open(template).read().replace("@NAME@", name))
for setting in settings:
    key, _, value = setting.partition("=")
    if value:
        doc["config"][key] = value
    else:
        doc["config"].pop(key, None)
print(json.dumps(doc))
