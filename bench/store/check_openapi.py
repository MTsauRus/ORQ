"""Validate the manual OpenAPI contract, examples and live JSON responses.

Use the uv venv with openapi-spec-validator, PyYAML and jsonschema installed.
Targets the local oht-store stack and its synthetic BULK-1M-20261026 dataset.
"""
import argparse
import datetime as dt
import json
from pathlib import Path
import urllib.request
import warnings

import yaml
from openapi_spec_validator import validate
with warnings.catch_warnings():
    warnings.simplefilter('ignore', DeprecationWarning)
    from jsonschema import Draft202012Validator, RefResolver

ROOT = Path(__file__).resolve().parents[2]


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--base-url', default='http://127.0.0.1:18080')
    ap.add_argument('--output', default='bench/results/STO-401/openapi.json')
    args = ap.parse_args()
    base = args.base_url.rstrip('/')
    source = (ROOT / 'backend/src/main/resources/static/openapi.yaml').read_bytes()
    spec = yaml.safe_load(source)
    validate(spec)
    resolver = RefResolver.from_schema(spec)
    examples = 0

    def resolve(value):
        if '$ref' in value:
            return resolver.resolve(value['$ref'])[1]
        return value

    def walk(value):
        nonlocal examples
        if isinstance(value, dict):
            if 'schema' in value:
                validator = Draft202012Validator(value['schema'], resolver=resolver)
                if 'example' in value:
                    validator.validate(value['example']); examples += 1
                for example in value.get('examples', {}).values():
                    example = resolve(example)
                    if 'value' in example:
                        validator.validate(example['value']); examples += 1
            for child in value.values():
                walk(child)
        elif isinstance(value, list):
            for child in value:
                walk(child)

    walk(spec)
    period = 'from=2030-01-01T00:00:00Z&to=2030-01-02T00:00:00Z'
    cases = [('/api/v1/logs', 'get', '?' + period + '&limit=2', None),
             ('/api/v1/logs/summary', 'get', '?' + period, None),
             ('/api/v1/logs/search', 'post', '', {'from': '2030-01-01T00:00:00Z',
              'to': '2030-01-02T00:00:00Z', 'limit': 2})]
    for path, method, query, body in cases:
        request = urllib.request.Request(base + path + query,
            data=None if body is None else json.dumps(body).encode(),
            headers={'Content-Type': 'application/json'})
        with urllib.request.urlopen(request, timeout=20) as response:
            assert response.status == 200
            value = json.load(response)
        contract = resolve(spec['paths'][path][method]['responses']['200'])
        Draft202012Validator(contract['content']['application/json']['schema'], resolver=resolver).validate(value)
    with urllib.request.urlopen(base + '/openapi.yaml', timeout=10) as response:
        assert response.read() == source, 'served contract differs from source'
    with urllib.request.urlopen(base + '/swagger-ui/index.html', timeout=10) as response:
        assert response.status == 200 and b'swagger-ui' in response.read()
    result = {'date': dt.datetime.now(dt.timezone.utc).isoformat(), 'passed': True,
              'operations': sum(m in ('get','post','put','patch','delete') for p in spec['paths'].values() for m in p),
              'examples': examples, 'liveResponses': len(cases), 'servedContractMatches': True,
              'swaggerHttp': 200, 'browserInteraction': 'not tested'}
    output = ROOT / args.output
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(json.dumps(result, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(result))


if __name__ == '__main__':
    main()
