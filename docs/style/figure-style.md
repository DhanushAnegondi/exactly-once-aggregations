# Figure style: replicate "A Visual Guide to Agent Harnesses" (Maarten Grootendorst)

Local reference images (not committed, third-party): `docs/style/ref/*.png`. Open one before drawing.

## Canvas
- 1456 px wide, pure white `#ffffff`, flat: no shadows, no gradients, square corners on boxes.
- Generous whitespace; one idea per figure; a grey caption centred below (`#666666`, regular, ~26 px).
- Bold section headings ~34 px centred above each half; comparisons split by a dotted vertical black line.

## Palette (fills, all with solid black borders)
| Role in our figures | Fill | Border / text |
|---|---|---|
| Container (a DAG, a transaction, the Airflow worker) | mint `#eff9ef` | black 3 px |
| Core engine box (Postgres core table, the Job) | lavender `#dee1f2` | black 4-5 px, bold text periwinkle `#5b6ac0` |
| Actors and outside systems (API, user, scheduler) | cream `#f2edde` | black 2 px, bold black text |
| Tab chips under a core box (stage / audit / publish) | solid black `#000000` | white bold text |
| File cards (raw files, SQL checks, hash rows) | mustard body `#f0ca7d` | black title bar, white monospace filename |
| Failure / rejected path chips | red `#c13e3e` | dashed darker border, radius 4, white bold mono |
| Result pill (hash equal, mismatch = 0) | purple `#aa52cd` | radius 8, white bold text |
| Progress or row bars | teal `#068e83` | rounded |

## Type
- Inter (bold for box titles, regular for arrow labels). JetBrains Mono bold for file names, SQL, hashes.
- Nothing handwritten, no emoji.

## Arrows
- Black 3 px. Connectors are straight, orthogonal, small filled triangle heads.
- Loops (retry, rerun) are smooth curves with open V heads.
- Labels sit beside the line in grey `#666666`, no background box.

## Rules for this repo
- Every label states a real name from the code (`stage.weather_hourly`, `ops.partition_hash`, `WeatherJob.run`).
- Every number comes from a captured run file; cite it in the figure's caption source line.
- Render to PNG at 2x and look at it before handing off. Light theme only.

## Decisions (M4.1)
- Font: Inter 4.1, embedded from `docs/style/fonts/` (rsms/inter official release, OFL); JetBrains Mono for code only.
- Black chips are tabs attached under a core box, never floating notes or lists; mustard cards for file/table lists.
- Cream only for external actors; no cream note boxes; no mono for prose; red only as small chips.
- Labels about 5 words, >= 20 px (code >= 18 px) on the 1456 px canvas; longer text goes to `docs/figures/CAPTIONS.md`.
- A label that crosses a dashed lifeline gets a white halo (`halo=True`).
- Sources: `docs/figures/src/` (`python3 g_<fig>.py`, then `uv run --with playwright python docs/figures/src/render.py`).
- The stack-diagram skill supplies official logos (`src/icons/`); its graph-paper template is not used (D-009).
