"""python test_mii_without_bids.py - a sale with no bid count is still scored."""
import numpy as np
import pandas as pd

import enhanced_mii_all_models as M

M.USE_SOCIAL_METRICS = False
rows = []
for i in range(40):
    rows.append(dict(manufacturer="BMW", model=f"BMW Model {i}", year=1990 + i % 20, date=pd.Timestamp("2026-12-10"), price=20000.0 + i * 1000,
                     views=5000.0 + i * 100, bids=np.nan if i % 2 else 30.0, comments=50.0, sold=1, sale_type="sold", data_source="BAT",
                     vehicle_class="car", auction_url=f"https://bringatrailer.com/listing/1990-bmw-model-{i}-1/"))
clean = M.clean_and_process_data(pd.DataFrame(rows))
assert len(clean) == 40, len(clean)
scored = M.calculate_mii_scores(clean)
assert len(scored) == 40 and scored["mii_score"].notna().all()
no_bids = scored[scored["bids"].isna()]
assert len(no_bids) == 20 and no_bids["bids_normalized"].isna().all()   # left out, not read as zero
M.generate_insights(scored)
print("MII without bids tests passed")
