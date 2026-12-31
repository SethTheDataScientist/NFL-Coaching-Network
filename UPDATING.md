# Updating the coaching network

Run `update_network.R`. In RStudio, open it and click **Source**. From PowerShell, in the project folder:

```powershell
& "C:\Program Files\R\R-4.5.2\bin\Rscript.exe" update_network.R
```

It takes about a minute. Run the Shiny app updater first, because this reads its EPA, WAR and head coach files.
The season is the newest one in the head coach data; pass `--season 2026` to choose another.

## What it does

1. Downloads playoff results from nflverse (this replaces typing them into `PlayoffResults.xlsm`).
   If the download fails it uses the last copy, and says so.
2. Reads all 32 staffs from Wikipedia into `Python Scrapers/staff_by_season/`. The script never changes `nfl_staff_updated_OC.csv` (1980-2025).
3. Rebuilds the network, coach values and candidate scores.
4. Saves everything at the end, so a failed run leaves the old results alone (apart from the staff file).

| Output | Where |
| --- | --- |
| Candidates, staff rankings, one staff per candidate | `Coaching Outputs/<next year> cycle/` |
| Next-season forecast and hiring rating | `coach_forecast.csv` and `forecast_history.csv`, same folder |
| Streamlit app data | `Network Vis/*.csv` |
| Nodes, edges, co-staff pairs | `Python Scrapers/*_v3.csv` |

Commit and push `Network Vis/` to update the online app.

## When to run it

- **During the season:** any time. Scores are provisional.
- **Just before Week 18 ends:** the most important run. Teams rewrite their staff pages for next year right
  after the season, so once the regular season is over the script keeps the last saved staffs.
  `--rescrape` overrides that.
- **After the Super Bowl:** the final run, with full playoff results.

## Things to check by hand (`pipeline/config/`)

- `play_calling_head_coaches.csv`: head coaches who call plays also count as a coordinator. Update every season.
- `staff_fixes.csv`: coordinators fired mid-season disappear from Wikipedia; add them back here.
- `name_aliases.csv`: Wikipedia spellings that differ from the name already in the network.
  It also separates current coaches from older ones with the same name (e.g. `Mike Smith (OLB coach)`).
- `head_coach_candidates.csv`: extra people to build staffs for, besides the top 40 candidates.
- `Python Scrapers/staff_by_season/review_<season>.csv`: new job titles and possible name matches from the last scrape.

After changing the first three, run again. Once the regular season is over these changes need `--rescrape`,
which reads whatever Wikipedia shows that day; editing the saved `nfl_staff_<season>.csv` directly is safer.

## Forecast and hiring rating

`coach_forecast.csv` sits beside the composite score and does not replace it.

- `next_score_same_job`: predicted score next season (0.5 = league average) if the coach keeps the same job.
  It uses the team's strength plus the coach's record against past expectations.
- `hiring_rating`: 0-100 rank on the coach's own record, pulled toward average when there is little of it.
- `chance_above_average_new_job`: chance of an above-average first season as a new head coach or coordinator.
- `this_season_forecast` and `this_season_actual`: what was predicted a year ago and what happened.
  `record_vs_expected` adds these gaps up over a career.

`performance_forecast.csv` predicts how well the unit itself will play next season if the coach keeps the job
(EPA and success rate for coordinators, point margin for head coaches; `performance_history.csv` has past seasons).

- `rank_at_job` and `chance_above_average`: use these as tiers. The order within the top five means nothing.
- It mostly measures the situation, not the coach, so it does not say who would do well somewhere else.
- `shortlist`: top 10 at the job who are also in the top third on `record_vs_expected`. In past seasons these did
  no better than the same number of names from the forecast alone (about 75% above average each).

## Candidates for new jobs

- `new_job_candidates.csv`: the 60 likeliest hires for head coach, OC and DC, ordered by how likely they are to be
  hired, not by how well they would do. It includes coaches out of the NFL for up to six years. In past
  cycles 12-17% of tier 1 (ranks 1-20) got the job, 8-10% of tier 2 (21-40) and 3-9% of tier 3 (41-60).
- `coordinator_fits.csv`: the likeliest OC and DC hires for each current head coach if that job opens, and for the 15
  likeliest new head coaches. More than half of coordinators have worked with their head coach before, so
  use this instead of the league-wide list whenever the head coach is known.
- `new_job_openings.csv`: the range of finishes (1-32) to expect at every team. Half of past hires landed inside
  best/worst_of_half and about 84% inside best/worst_80. The range is the same for every candidate, because nothing
  known about a coach beforehand made it more accurate.

`pipeline/tests/backtest_hiring.R` replays past cycles and writes `Coaching Outputs/hiring_accuracy.csv` and
`hiring_class_review.csv`. Rerun it after the Super Bowl; it takes about a minute.

`pipeline/tests/backtest_forecast.R` checks the scores against what really happened and writes
`Coaching Outputs/forecast_accuracy.csv` and `head_coach_hires_backtest.csv`. Rerun it after the Super Bowl.

## Known differences from the January 2026 version

- Seasons missing from `scheme_df.rds` (2026 on) get a neutral scheme value, because the code that made that file is gone.
- Influence scores send credit from assistants up to their bosses, as the app describes. The code behind the old
  file was not saved, so the scores differ from it (rank correlation about 0.9).

`pipeline/tests/check_against_2025.R` compares the pipeline with the January 2026 outputs.

## Name corrections (December 2026)

`Python Scrapers/name_changes.csv` lists every staff row whose name was corrected, with the old name.
`Python Scrapers/name_review.csv` holds the evidence and the names still to decide.

Eleven rows for five staff aides listed as head coaches were also relabelled: Berj Najarian (2016-21, 2023), Bret Bielema (2018),
Andre Johnson (2019), Dan Shamash (2013) and Ryan Paganetti (2025).
