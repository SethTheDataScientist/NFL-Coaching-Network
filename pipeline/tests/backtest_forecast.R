# How well do the scores predict what happened next? Run from the project folder. Takes one to two minutes.
# Writes "Coaching Outputs/forecast_accuracy.csv" and "head_coach_hires_backtest.csv".
suppressPackageStartupMessages({library(tidyverse); library(readxl)})
for (f in c("values", "network", "forecast", "hiring")) source(paste0("pipeline/functions_", f, ".R"))
main <- readLines("update_network.R")               # same file paths as the update
eval(parse(text = main[seq(grep("^SHINY", main), grep("^TEAM_CODES", main))]))
epa <- readRDS(EPA_FILE); war <- readRDS(WAR_FILE); cwoe <- readRDS(HC_FILE); season <- max(cwoe$season)
epa <- use_plain_success(epa, load_success(epa, "pipeline/cache/success_rate.rds", refresh = FALSE))
schedule <- readRDS("pipeline/cache/schedule.rds") %>% filter(season >= 2011); scheme <- readRDS("R analysis Files/Data needed/scheme_df.rds")
closeness <- read_excel("R analysis Files/Data needed/closeness_mapping_manual.xlsx")
codes <- read_xlsx(TEAM_CODES) %>% distinct(`Full Name`, Code)
staff <- c("Python Scrapers/nfl_staff_updated_OC.csv", list.files("Python Scrapers/staff_by_season", "^nfl_staff_\\d{4}\\.csv$", full.names = TRUE)) %>%
  map_dfr(~ read_csv(.x, col_types = cols(.default = "c", Year = "i"))) %>% filter(Year <= season)
net <- build_network(staff)
f <- run_forecast(net, codes, epa, war, cwoe, schedule, scheme, season)

# The composite score as it would have been before each season
composite <- map_dfr(FIRST_CUTOFF:(season - 1), function(cutoff) {
  upto <- function(d) filter(ungroup(d), season <= cutoff)
  n <- net; n$costaff <- filter(n$costaff, year <= cutoff)
  score_pairs(n, closeness, codes, build_hc_values(upto(cwoe), playoff_values(upto(schedule))),
              build_role_values(suppressMessages(build_teams_epa_oe(upto(epa), upto(war), upto(scheme)))),
              build_position_values(build_position_group_oe(upto(war))), cutoff) %>%
    score_candidates(closeness) %>%
    transmute(id = from_coach_id, year = cutoff + 1, composite = CompositeValue, coordinator_score = CoordinatorScore, best = MaxValue.x, network = MeanValue.y) })

# Correlation with a 95% range; whole team-seasons are resampled because staffs share results
corr <- function(d, x, y, w = rep(1, nrow(d)), cluster = seq_len(nrow(d)), n = 1000) {
  ok <- !is.na(d[[x]]) & !is.na(d[[y]]); a <- d[[x]][ok]; b <- d[[y]][ok]; w <- w[ok]
  r <- function(i) cov.wt(cbind(a[i], b[i]), w[i], cor = TRUE)$cor[1, 2]
  g <- split(seq_along(a), cluster[ok]); set.seed(1)
  q <- quantile(replicate(n, r(unlist(g[sample(length(g), replace = TRUE)], use.names = FALSE))), c(.025, .975))
  tibble(measure = x, n = length(a), correlation = r(seq_along(a)), low = q[[1]], high = q[[2]])
}
h <- f$history %>% left_join(composite, by = c("id", "year")) %>% mutate(team_year = paste(Code, year))
groups <- list("All coaches" = rep(TRUE, nrow(h)), "Head coaches and coordinators" = h$level <= 2)
score_test <- imap_dfr(groups, ~ map_dfr(c("composite", "forecast"), function(m) corr(h[.x, ], m, "z", unit_weight(h)[.x], h$team_year[.x])) %>%
                         mutate(test = paste("Next season's score:", .y), .before = 1))
new_co <- f$pairs %>% filter(new_lead_job, level == 2) %>% left_join(composite, by = c("id", "year"))
co_test <- map_dfr(c("composite", "coordinator_score", "best", "network", "record"), ~ corr(new_co, .x, "z", cluster = paste(new_co$Code, new_co$year))) %>%
  mutate(test = "New coordinators: first-season score", .before = 1)
# The same against points scored or allowed (opponent-adjusted), beyond what the team's previous season predicted
points <- above_expected(list(ratings = team_ratings(readRDS("pipeline/cache/schedule.rds"))), 1)
new_co <- new_co %>% left_join(points, by = c("year", "Code", "side")) %>% group_by(year) %>%
  mutate(across(c(composite, coordinator_score, network, record), ~ as.numeric(scale(.x)), .names = "{.col}_z")) %>% ungroup()
points_test <- map_dfr(c("composite", "coordinator_score", "network", "record"),
                       ~ corr(new_co, paste0(.x, "_z"), "over", cluster = paste(new_co$Code, new_co$year)) %>% mutate(measure = .x)) %>%
  mutate(test = "New coordinators: points vs expected", .before = 1)

# Head coach hires: first three seasons, compared with the record of the team they took over
g <- schedule %>% filter(game_type == "REG", !is.na(result))
games <- bind_rows(transmute(g, season, week, team = home_team, coach = home_coach, m = result),
                   transmute(g, season, week, team = away_team, coach = away_coach, m = -result)) %>%
  mutate(team = recode(team, OAK = "LV", SD = "LAC", STL = "LA"))
plain <- function(x) gsub("[^a-z]", "", tolower(gsub(",? (Jr|Sr|III|II)\\.?$", "", x)))
hires <- games %>% group_by(season, team) %>% slice_min(week, n = 1, with_ties = FALSE) %>% ungroup() %>% select(season, team, coach) %>%
  filter(season > FIRST_CUTOFF) %>%
  anti_join(games %>% distinct(season, team, coach) %>% mutate(season = season + 1), by = c("season", "team", "coach")) %>%
  left_join(rename(games, played = season), by = c("team", "coach"), relationship = "many-to-many") %>%
  filter(played >= season, played < season + 3) %>%
  group_by(season, team, coach) %>% summarise(games = n(), wins = mean((m > 0) + .5 * (m == 0)), point_diff = mean(m), .groups = "drop") %>%
  left_join(games %>% group_by(season = season + 1, team) %>% summarise(before = mean(m), .groups = "drop"), by = c("season", "team"))
known <- f$pairs %>% filter(level == 1) %>% transmute(season = year, id, key = plain(coach), record, vs_expected, from_role) %>%
  left_join(composite, by = c("id", "season" = "year"))
tested <- hires %>% mutate(key = plain(coach)) %>% inner_join(known, by = c("season", "key"))
tested$gain <- resid(lm(point_diff ~ before, tested))
hc_test <- map_dfr(c("wins", "gain"), function(y) map_dfr(c("composite", "best", "network", "record"), ~ corr(tested, .x, y)) %>%
                     mutate(test = paste("New head coaches, first 3 seasons:", if (y == "wins") "win rate" else "point margin vs team before"), .before = 1))
# How well the unit played: performance forecast, and whether the shortlist picks better than the
# same number of names taken from the top of the forecast
performance <- run_performance(f, epa, cwoe, schedule, season)
p <- performance$history %>% left_join(composite, by = c("id", "year"))
perf_test <- map_dfr(c("composite", "record", "forecast"), ~ corr(p, .x, "performance", cluster = paste(p$Code, p$year))) %>%
  mutate(test = "Next season's unit performance: head coaches and coordinators", .before = 1)
p <- p %>% group_by(year, role) %>% mutate(same_size = rank <= sum(shortlist)) %>% ungroup()
cat("Above-average share: shortlist", round(mean(p$performance[p$shortlist] > 0), 3), "| same number from the forecast alone",
    round(mean(p$performance[p$same_size] > 0), 3), "| names", sum(p$shortlist), "\n")
accuracy <- bind_rows(score_test, perf_test, co_test, points_test, hc_test) %>% mutate(across(where(is.numeric), ~ round(.x, 3)))
print(as.data.frame(accuracy))
cat(nrow(hires), "hires,", nrow(tested), "with an NFL job the season before\n")
for (m in c("composite", "record")) print(tested %>% mutate(third = ntile(.data[[m]], 3)) %>% group_by(third) %>%
  summarise(measure = m, hires = n(), win_rate = mean(wins), point_margin = mean(point_diff), .groups = "drop"))
write_csv(accuracy, "Coaching Outputs/forecast_accuracy.csv")
write_csv(tested %>% select(season, team, coach, from_role, composite, record, games, wins, point_diff, before) %>% arrange(season, team) %>%
            mutate(across(where(is.numeric), ~ round(.x, 3))), "Coaching Outputs/head_coach_hires_backtest.csv")
