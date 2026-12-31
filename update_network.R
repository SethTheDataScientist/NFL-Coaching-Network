# Updates the whole coaching network analysis. Run this one file: open it in RStudio and click
# Source, or use Rscript. See UPDATING.md.
#
# Options (Rscript only):
#   --season 2026   season to update (default: newest season in the head coach data)
#   --rescrape      re-read Wikipedia even though the regular season is over
#   --skip-scrape   use the saved staff file as it is

# Settings ---------------------------------------------------------------------------
SHINY      <- "C:/Users/sethl/OneDrive/R/R files/NFL/Shiny Apps"
EPA_FILE   <- file.path(SHINY, "Season_EPA_Tracker/data/EPA_data.rds")
WAR_FILE   <- file.path(SHINY, "WAR_positiongroup/data/IndivWARData.rds")
HC_FILE    <- file.path(SHINY, "WAR_positiongroup/data/CWOE.rds")
TEAM_CODES <- "C:/Users/sethl/OneDrive/Excel Files/Football/Data Csv/NFL Conversion Names.xlsm"
N_STAFFS   <- 40     # build hypothetical staffs for this many top candidates

# Setup ------------------------------------------------------------------------------
suppressPackageStartupMessages({library(tidyverse); library(readxl); library(igraph)})
options(readr.show_col_types = FALSE)

script_path <- function() {
  for (f in rev(sys.frames())) if (!is.null(f$ofile)) return(f$ofile)
  a <- grep("^--file=", commandArgs(), value = TRUE)
  if (length(a)) gsub("~+~", " ", sub("^--file=", "", a[1]), fixed = TRUE) else "update_network.R"
}
root <- dirname(normalizePath(script_path(), winslash = "/"))
at <- function(...) file.path(root, ...)
if (!file.exists(at("pipeline/functions_network.R"))) stop("Can't find the project folder; open the project folder first.")
source(at("pipeline/functions_values.R")); source(at("pipeline/functions_network.R"))
source(at("pipeline/functions_forecast.R")); source(at("pipeline/functions_hiring.R"))

args <- commandArgs(trailingOnly = TRUE)
step <- function(...) message(format(Sys.time(), "%H:%M:%S  "), ...)
notes <- character()
note <- function(...) { notes <<- c(notes, paste0(...)); message("  NOTE: ", ...) }

# 1. Team results ----------------------------------------------------------------------
step("Reading EPA, WAR and head coach data")
epa <- readRDS(EPA_FILE); war <- readRDS(WAR_FILE); cwoe <- readRDS(HC_FILE)
season <- if ("--season" %in% args) as.integer(args[match("--season", args) + 1]) else as.integer(max(cwoe$season))
if (is.na(season)) stop("--season needs a year, e.g. --season 2026")
for (d in list(list("EPA", epa), list("WAR", war), list("Head coach", cwoe))) if (!season %in% d[[2]]$season)
  stop(d[[1]], " data has no ", season, " season yet. Run the Shiny app updater first.")
epa <- filter(epa, season <= !!season); war <- filter(war, season <= !!season); cwoe <- filter(cwoe, season <= !!season)

step("Downloading the schedule and playoff results")
schedule_copy <- at("pipeline/cache/schedule.rds")
sources <- list(
  function() readRDS(gzcon(url("https://github.com/nflverse/nflverse-data/releases/download/schedules/games.rds", "rb"))),
  function() { nflreadr::clear_cache(); nflreadr::load_schedules(1999:season) })
schedule <- NULL
for (get in rep(sources, 2)) {
  schedule <- tryCatch(suppressWarnings(as_tibble(get())) %>% filter(season <= !!season), error = function(e) NULL)
  if (season %in% schedule$season) break
  schedule <- NULL; Sys.sleep(2)
}
if (!is.null(schedule)) {
  dir.create(dirname(schedule_copy), showWarnings = FALSE); saveRDS(schedule, schedule_copy)
} else {
  if (file.exists(schedule_copy)) schedule <- readRDS(schedule_copy)
  if (!season %in% schedule$season) stop("Could not download the nflverse schedule. Nothing was changed; try again in a few minutes.")
  note("Schedule download failed; used the copy from ", format(file.mtime(schedule_copy), "%b %d"), ". Rerun later if games were played since.")
}
games <- schedule                             # every season since 1999, for the hiring history
schedule <- filter(schedule, season >= 2011)
now <- filter(schedule, season == !!season)
regular_done <- !anyNA(now$result[now$game_type == "REG"])
season_done <- any(now$game_type == "SB" & !is.na(now$result))
if (!season_done) note(season, " is not finished (", sum(!is.na(now$result)), " games played), so scores are provisional. Rerun after the Super Bowl.")

step("Reading success rates from play-by-play")
epa <- use_plain_success(epa, load_success(epa, at("pipeline/cache/success_rate.rds")))

# 2. Staffs ----------------------------------------------------------------------------
# Teams rewrite their Wikipedia staff pages for next year right after the regular season, so the
# saved staff is locked from then on.
staff_file <- at("Python Scrapers/staff_by_season", paste0("nfl_staff_", season, ".csv"))
history <- read_csv(at("Python Scrapers/nfl_staff_updated_OC.csv"), guess_max = Inf, col_types = cols(.default = "c", Year = "i"))
if (season > max(history$Year)) {
  locked <- regular_done && file.exists(staff_file) && !"--rescrape" %in% args
  if ("--skip-scrape" %in% args || locked) {
    if (!file.exists(staff_file)) stop("No saved staff file for ", season, "; run without --skip-scrape.")
    step("Using the saved ", season, " staffs", if (locked) " (regular season is over)")
  } else {
    if (regular_done) note("Staffs were read after the regular season ended, so some may already show next year's hires.")
    step("Reading ", season, " staffs from Wikipedia")
    status <- system2("python", c(shQuote(at("pipeline/scrape_staff.py")), "--season", season))
    if (status != 0) stop("The staff scrape failed (see above). Nothing else was changed.")
  }
}
saved <- list.files(at("Python Scrapers/staff_by_season"), "^nfl_staff_\\d{4}\\.csv$", full.names = TRUE)
staff <- map_dfr(saved, ~ read_csv(.x, col_types = cols(.default = "c", Year = "i"))) %>%
  filter(Year > max(history$Year), Year <= season) %>%
  bind_rows(history, .)
if (!season %in% staff$Year) stop("No staff rows for ", season)
gaps <- setdiff(2011:season, unique(staff$Year))
if (length(gaps)) note("No staff data for ", paste(gaps, collapse = ", "))

# 3. Values and network ------------------------------------------------------------------
step("Calculating EPA and WAR over expected")
scheme <- readRDS(at("R analysis Files/Data needed/scheme_df.rds"))
teams <- build_teams_epa_oe(epa, war, scheme)
positions <- build_position_group_oe(war)
hc <- build_hc_values(cwoe, playoff_values(schedule))
closeness <- read_excel(at("R analysis Files/Data needed/closeness_mapping_manual.xlsx"))
codes <- read_xlsx(TEAM_CODES) %>% distinct(`Full Name`, Code)

step("Building the network")
net <- build_network(staff)
pairs <- score_pairs(net, closeness, codes, hc, build_role_values(teams), build_position_values(positions), season)

current_hc <- pairs %>% filter(year == season, from_role.x == "Head Coach") %>% distinct(Code, coach.x, Value.x)
if (n_distinct(current_hc$Code) != 32) stop("Only ", n_distinct(current_hc$Code), " teams have a ", season, " head coach.")
unscored <- filter(current_hc, is.na(Value.x))
if (nrow(unscored)) note("Head coaches with no value (name differs from the head coach data?): ", paste(unscored$coach.x, collapse = ", "))

step("Scoring candidates")
candidates <- score_candidates(pairs, closeness)
# The composite as it was before the expectation fix, for comparison
before_fix <- score_pairs(net, closeness, codes, hc, build_role_values(suppressMessages(build_teams_epa_oe(epa, war, scheme, before_fix = TRUE))),
                          build_position_values(build_position_group_oe(war, before_fix = TRUE)), season) %>% score_candidates(closeness)
candidates <- candidates %>% left_join(before_fix %>% select(from_coach_id, CompositeBeforeFix = CompositeValue), by = "from_coach_id")
filtered <- filter_candidates(candidates, season)

step("Forecasting next season (rebuilds every past season; about 40 seconds)")
forecast <- run_forecast(net, codes, epa, war, cwoe, schedule, scheme, season)
performance <- run_performance(forecast, epa, cwoe, schedule, season)
forecasts <- c(forecast_tables(forecast, season), performance_tables(performance, season))

step("Ranking candidates for head coach, OC and DC jobs")
hiring <- hiring_data(staff, codes, games, season)
openings <- run_openings(forecast, performance, epa, cwoe, schedule, season)
forecasts <- c(forecasts, hiring_tables(hiring, run_hiring(hiring, openings)))

step("Building the app tables")
app <- app_tables(net, closeness)

# 4. Hypothetical staffs -----------------------------------------------------------------
step("Building hypothetical staffs")
extra <- read_csv(at("pipeline/config/head_coach_candidates.csv"), comment = "#", col_types = "c")$name
top <- filtered %>%
  filter(last_year == season, last_role %in% c("Offensive Coordinator", "Defensive Coordinator", "Specialist Coordinator")) %>%
  slice_head(n = N_STAFFS) %>% pull(Name)
search <- prepare_staff_search(pairs, closeness, season)
hopefuls <- unique(c(extra, top))
staffs <- set_names(map(hopefuls, ~ recommend_staff(search, .x)), hopefuls) %>% compact()
if (length(setdiff(extra, names(staffs)))) note("Not found in recent staffs: ", paste(setdiff(extra, names(staffs)), collapse = ", "))

# 5. Save, only now that everything worked ---------------------------------------------------
step("Saving")
out <- at("Coaching Outputs", paste(season + 1, "cycle"))
dir.create(file.path(out, "staff_recommendations"), recursive = TRUE, showWarnings = FALSE)
unlink(list.files(file.path(out, "staff_recommendations"), "_staff_recommendations\\.csv$", full.names = TRUE))
write_csv(net$nodes, at("Python Scrapers/nodes_v3.csv"), na = "")
write_csv(net$edges, at("Python Scrapers/edges_df_v3.csv"), na = "")
write_csv(net$costaff, at("Python Scrapers/costaff_df_v3.csv"), na = "")
iwalk(app, ~ write_csv(.x, at("Network Vis", paste0(.y, ".csv"))))
write_csv(candidates, file.path(out, "candidates_all.csv"))
write_csv(filtered, file.path(out, "candidates_filtered.csv"))
iwalk(forecasts, ~ write_csv(.x, file.path(out, paste0(.y, ".csv")), na = ""))
write_csv(rank_staffs(staffs), file.path(out, "staff_rankings.csv"))
iwalk(staffs, ~ write_csv(.x, file.path(out, "staff_recommendations", paste0(.y, "_staff_recommendations.csv"))))

step("Done: ", season, " season, ", nrow(net$nodes), " coaches, ", nrow(filtered), " current candidates")
message("Results: ", out)
if (length(notes)) message("\nNotes:\n", paste0("- ", notes, collapse = "\n"))
print(head(filtered %>% filter(last_role != "Head Coach") %>% select(Name, last_team, last_role, last_subcat, CompositeValue), 15))
