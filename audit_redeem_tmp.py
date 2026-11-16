from collections import defaultdict

from weather_runtime.dynamic_exit import _is_weather_position
from weather_runtime.env import load_dotenv, trading_config
from weather_runtime.orders import fetch_positions

load_dotenv()
positions = fetch_positions(status='REDEEMABLE', config=trading_config())
weather = [p for p in positions if _is_weather_position(p) and p.get('redeemable')]
groups = defaultdict(list)
for position in weather:
    groups[str(position.get('condition_id') or '')].append(position)
print('all_redeemable', len(positions), 'weather_redeemable', len(weather), 'unique_conditions', len(groups))
for condition, rows in groups.items():
    value = sum(float(row.get('current_value') or 0) for row in rows)
    print('condition', condition[-12:], 'positions', len(rows), 'value', round(value, 4))
    for row in rows:
        print(' ', row.get('slug'), row.get('outcome'), 'size', row.get('current_size'),
              'value', row.get('current_value'), 'redeemable', row.get('redeemable'))
