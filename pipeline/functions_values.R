# Turns team results into role values (0-1 percentiles) for every season.
# Cleaned-up versions of epa_oe.R, war_oe.R and the value sections of setup_final_df.R;
# the formulas are unchanged, except that expectations no longer include the season being judged
# (`before_fix = TRUE` gives the original version).

# Average of up to three earlier seasons. Rows must run from newest to oldest. A season split over several
# rows (a player who changed teams) never counts toward itself. `fill` is used when there is no earlier season.
earlier_average <- function(x, season, fill) {
  n <- length(x); start <- n + 2L - match(season, rev(season)); end <- pmin(start + 2L, n)
  total <- c(0, cumsum(x)); ok <- start <= n
  out <- rep_len(as.numeric(fill), n)
  out[ok] <- (total[end[ok] + 1] - total[start[ok]]) / (end[ok] - start[ok] + 1)
  out
}

# EPA over expected ------------------------------------------------------------
# One row per team-season. In-season EPA is pulled toward the season average for older weeks.
season_epa <- function(epa_data) {
  metrics <- c("FinEPA.x", "FinPassEPA.x", "FinRushEPA.x", "FinEPA.y", "FinPassEPA.y", "FinRushEPA.y")
  epa_data %>%
    ungroup() %>%
    filter(Type == "Include all plays") %>%
    mutate(MaxWeek   = if_else(season >= 2021, 18, 17),
           WeeksBack = MaxWeek - Week) %>%
    group_by(season, posteam) %>%
    summarise(across(all_of(metrics), ~ mean(if_else(
      WeeksBack < 0, .x, (.x + WeeksBack * mean(.x)) / (WeeksBack + 1)))), .groups = "drop")
}

# Scheme PCs exist only for seasons in scheme_df.rds. Later seasons get the latest season's
# league average, i.e. no scheme adjustment (tested: 0.99+ correlation with the full version).
fill_scheme <- function(scheme_df, team_seasons) {
  latest <- scheme_df %>% filter(season == max(season)) %>%
    summarise(across(starts_with("PC"), mean))
  out <- left_join(team_seasons, scheme_df, by = c("season", "posteam"))
  missing <- is.na(out$PC1.x)
  if (any(missing)) {
    message("  no scheme PCs for ", paste(sort(unique(out$season[missing])), collapse = ", "),
            ": using a neutral scheme value")
    for (pc in names(latest)) out[[pc]][missing] <- latest[[pc]]
  }
  out
}

build_teams_epa_oe <- function(epa_data, war_data, scheme_df, before_fix = FALSE) {
  epa <- season_epa(epa_data)
  war <- bind_rows(
    war_data %>% group_by(season, team_name, unit = SideofBall) %>%
      summarise(WAR = sum(WAR, na.rm = TRUE), .groups = "drop") %>%
      filter(unit %in% c("QB", "SKILL", "OL", "DL", "LB", "DB")),
    war_data %>% filter(position == "HB") %>% group_by(season, team_name) %>%
      summarise(WAR = sum(WAR, na.rm = TRUE), .groups = "drop") %>% mutate(unit = "HB")
  ) %>% pivot_wider(names_from = unit, values_from = WAR)

  base <- epa %>%
    fill_scheme(scheme_df, .) %>%
    left_join(war, by = c("season", "posteam" = "team_name")) %>%
    group_by(posteam) %>% arrange(desc(season), .by_group = TRUE) %>%
    mutate(across(starts_with("Fin"), ~ if (before_fix) zoo::rollmean(.x, k = 3, align = "left", fill = 0)
                  else earlier_average(.x, season, NA), .names = "prior_{.col}")) %>%
    ungroup()
  # The first season has nothing before it: expect the league average
  for (m in grep("^Fin", names(base), value = TRUE)) {
    prior <- paste0("prior_", m)
    base[[prior]] <- coalesce(base[[prior]], ave(base[[m]], base$season))
  }

  over_expected <- function(metric, predictors) {
    f <- reformulate(c(predictors, paste0("prior_", metric)), metric)
    base[[metric]] - predict(lm(f, data = base), newdata = base)
  }
  off <- c("PC1.x", "PC2.x"); def <- c("PC1.y", "PC2.y")
  base %>% transmute(
    season, posteam,
    FinEPA.x,     epa_oe.x      = over_expected("FinEPA.x",     c(off, "OL", "SKILL", "QB")),
    FinPassEPA.x, pass_epa_oe.x = over_expected("FinPassEPA.x", c(off, "SKILL", "QB")),
    FinRushEPA.x, rush_epa_oe.x = over_expected("FinRushEPA.x", c(off, "HB", "OL")),
    FinEPA.y,     epa_oe.y      = over_expected("FinEPA.y",     c(def, "DL", "DB", "LB")),
    FinPassEPA.y, pass_epa_oe.y = over_expected("FinPassEPA.y", c(def, "DB", "DL")),
    FinRushEPA.y, rush_epa_oe.y = over_expected("FinRushEPA.y", c(def, "DL", "LB")))
}

# Plain success rate --------------------------------------------------------------
# Share of plays with positive EPA, from nflverse play-by-play. The app's own success rate weights each play
# by win probability, so it reflects game situation about as much as play.
PLAYS_URL <- "https://github.com/nflverse/nflverse-data/releases/download/pbp/play_by_play_%d.csv.gz"
success_by_game <- function(file) {
  read_csv(file, progress = FALSE, col_types = cols(.default = "d", posteam = "c", defteam = "c"),
           col_select = c(season, week, posteam, defteam, epa, pass, play, down)) %>%
    filter(play == 1, epa != 0, !is.na(epa), !is.na(down)) %>%
    mutate(across(c(posteam, defteam), ~ recode(.x, OAK = "LV", SD = "LAC", STL = "LA"))) %>%
    group_by(season, Week = week, off = posteam, def = defteam) %>%
    summarise(success = mean(epa > 0), pass_success = mean(epa[pass == 1] > 0), .groups = "drop")
}
# Game results for every season in `epa`. `cache` keeps them, so only new seasons, and the newest one, are downloaded.
load_success <- function(epa, cache, refresh = TRUE) {
  wanted <- sort(unique(epa$season)); saved <- if (file.exists(cache)) readRDS(cache) else NULL
  get <- setdiff(wanted, saved$season); if (refresh) get <- union(get, max(wanted))
  if (length(get) > 1) message("  downloading play-by-play for ", length(get), " seasons (about 20 MB each)")
  limit <- options(timeout = 600); on.exit(options(limit))
  for (y in get) {
    file <- tempfile(fileext = ".csv.gz")
    new <- tryCatch({ download.file(sprintf(PLAYS_URL, y), file, mode = "wb", quiet = TRUE); success_by_game(file) },
                    error = function(e) NULL, warning = function(w) NULL)
    unlink(file)
    if (!is.null(new)) { saved <- bind_rows(if (!is.null(saved)) filter(saved, season != y), new)
      dir.create(dirname(cache), showWarnings = FALSE); saveRDS(saved, cache)
    } else if (y %in% saved$season) message("  play-by-play download failed; using the saved ", y, " plays")
    else stop("Could not download the ", y, " play-by-play from nflverse. Try again in a few minutes.")
  }
  filter(saved, season %in% wanted)
}
# Swap the plain rates into the EPA data, adjusted for the opponent the same way as the app
use_plain_success <- function(epa, success) {
  adjust <- function(d, opponent) d %>% group_by(season) %>%
    mutate(across(c(success, pass_success), ~ .x - (ave(.x, .data[[opponent]]) - mean(.x)))) %>% ungroup()
  offense <- adjust(success, "def") %>% select(season, Week, posteam = off, s.x = success, p.x = pass_success)
  defense <- adjust(success, "off") %>% select(season, Week, posteam = def, s.y = success, p.y = pass_success)
  out <- epa %>% ungroup() %>% left_join(offense, by = c("season", "Week", "posteam")) %>% left_join(defense, by = c("season", "Week", "posteam"))
  missing <- sum(is.na(out$s.x) & out$Type == "Include all plays")
  if (missing) message("  ", missing, " team-games are not in the play-by-play yet and are left out of the success rate")
  out %>% mutate(FinSuccessRate.x = s.x, FinSuccessRate.y = s.y, FinPassSuccessRate.x = p.x, FinPassSuccessRate.y = p.y) %>%
    select(-s.x, -s.y, -p.x, -p.y)
}

# Position-group WAR over expected ----------------------------------------------
build_position_group_oe <- function(war_data, before_fix = FALSE) {
  war <- war_data %>%
    ungroup() %>%
    arrange(season) %>%
    group_by(player_id, team_name) %>%
    mutate(years_on_team = row_number()) %>%
    ungroup() %>%
    mutate(pos_group = case_when(position %in% c("CB", "S") ~ "DB",
                                 position %in% c("ED", "DI") ~ "DL",
                                 position == "HB" ~ "RB",
                                 position %in% c("G", "OC", "OT") ~ "OL",
                                 TRUE ~ position))
  age_curve <- war %>% group_by(Years, position) %>%
    summarise(age_war = mean(WAR, na.rm = TRUE), .groups = "drop")

  players <- war %>%
    na.omit() %>%
    group_by(player_id) %>%
    arrange(desc(season), .by_group = TRUE) %>%
    mutate(prior_war = if (before_fix) zoo::rollmean(WAR, k = 3, align = "left", fill = PosAvg)
           else earlier_average(WAR, season, PosAvg)) %>%
    ungroup() %>%
    left_join(age_curve, by = c("Years", "position")) %>%
    filter(pos_group %in% c("QB", "WR", "TE", "RB", "OL", "DL", "DB", "LB")) %>%
    group_by(pos_group) %>%
    group_modify(~ mutate(.x, war_oe = WAR - predict(
      lm(WAR ~ Years + years_on_team + age_war + prior_war, data = .x), newdata = .x))) %>%
    ungroup()

  lost_value <- war %>%
    filter(Snaps >= 250) %>%
    group_by(player_id) %>%
    mutate(Diff = max(WAR) - WAR,
           Diff = case_when(Years == 1 & season == 2011 ~ Diff * 1.5,
                            Years <= 4 ~ Years / 4 * Diff,
                            TRUE ~ 5 / Years * Diff)) %>%
    group_by(season, team_name, pos_group) %>%
    summarise(LostValue = sum(Diff, na.rm = TRUE), TeamValue = sum(WAR, na.rm = TRUE),
              Ratio = abs(LostValue / TeamValue), .groups = "drop")

  players %>%
    group_by(season, team_name, pos_group) %>%
    summarise(WAR = sum(WAR, na.rm = TRUE), WAR_oe = sum(war_oe, na.rm = TRUE), .groups = "drop") %>%
    left_join(lost_value, by = c("season", "team_name", "pos_group"))
}

# Playoff results ----------------------------------------------------------------
# From the nflverse schedule: 0 missed, 2 lost wild card, 3 divisional, 4 conference title game,
# 5 lost Super Bowl, 6 won it (same scale as PlayoffResults.xlsm). `alive` marks teams whose
# season is not finished yet.
playoff_values <- function(schedule) {
  games <- bind_rows(
    schedule %>% transmute(season, game_type, team = home_team, conf_opp = away_team, margin = result),
    schedule %>% transmute(season, game_type, team = away_team, conf_opp = home_team, margin = -result)) %>%
    mutate(team = recode(team, OAK = "LV", SD = "LAC", STL = "LA"))
  round_value <- c(WC = 2, DIV = 3, CON = 4, SB = 5)
  afc <- c("BAL","BUF","CIN","CLE","DEN","HOU","IND","JAX","KC","LAC","LV","MIA","NE","NYJ","PIT","TEN")

  games %>%
    group_by(season, team) %>%
    summarise(
      wins       = sum(game_type == "REG" & margin > 0, na.rm = TRUE) + 0.5 * sum(game_type == "REG" & margin == 0, na.rm = TRUE),
      reg_done   = !anyNA(margin[game_type == "REG"]),
      reached    = max(c(0, round_value[game_type[game_type != "REG"]])),
      lost       = any(game_type != "REG" & margin < 0, na.rm = TRUE),
      champion   = any(game_type == "SB" & margin > 0, na.rm = TRUE), .groups = "drop") %>%
    group_by(season) %>%
    mutate(season_over = any(champion), wc_set = any(reached >= 2), div_set = sum(reached >= 3) >= 8) %>%
    group_by(season, conf = team %in% afc) %>%
    # Until the divisional round is scheduled, the bye team is the best record without a wild-card game.
    mutate(bye = wc_set & !div_set & reached == 0 & wins == max(wins[reached == 0], -1)) %>%
    ungroup() %>%
    transmute(season, team,
              Value = if_else(champion, 6, as.numeric(reached)),
              alive = !season_over & !lost & (!wc_set | reached > 0 | bye))
}

# Head coach value ----------------------------------------------------------------
build_hc_values <- function(cwoe, playoffs) {
  cwoe %>%
    ungroup() %>%
    transmute(season, posteam, coach = HC, CWOE, predicted = FinalOutput * 5) %>%
    left_join(playoffs, by = c("season", "posteam" = "team")) %>%
    mutate(alive = coalesce(alive, FALSE), Value = coalesce(Value, 0),
           # Unfinished season: assume the team finishes where the model expects, so an
           # in-season run neither rewards nor punishes a coach for unplayed games.
           Value = if_else(alive, pmax(Value, predicted), Value),
           VsExpected = Value - predicted) %>%
    group_by(season, posteam, coach) %>%
    summarise(across(c(CWOE, predicted, Value, VsExpected), mean), .groups = "drop") %>%
    mutate(value = percent_rank((VsExpected * 3 + predicted * 2 + Value + CWOE * 2) / 8)) %>%
    select(season, posteam, coach, value)
}

# Long lookup: season, team, role (+ side/subcategory) -> value ---------------------
build_role_values <- function(teams_epa_oe) {
  t <- ungroup(teams_epa_oe)
  pr <- percent_rank
  overall <- function(s) (t[[paste0("epa_oe", s)]] * 4 + t[[paste0("FinEPA", s)]] * 2 +
                            t[[paste0("FinPassEPA", s)]] + t[[paste0("FinRushEPA", s)]]) / 8
  part <- function(kind, Kind, s) (t[[paste0(kind, "_epa_oe", s)]] * 2 + t[[paste0("Fin", Kind, "EPA", s)]]) / 3
  op <- pr(part("pass", "Pass", ".x")); or <- pr(part("rush", "Rush", ".x"))
  dp <- 1 - pr(part("pass", "Pass", ".y")); dr <- 1 - pr(part("rush", "Rush", ".y"))
  row <- function(role, side, sub, value) tibble(season = t$season, posteam = t$posteam, role, side, sub, value)
  list(
    coordinator = bind_rows(
      tibble(season = t$season, posteam = t$posteam, role = "Offensive Coordinator", value = pr(overall(".x"))),
      tibble(season = t$season, posteam = t$posteam, role = "Defensive Coordinator", value = 1 - pr(overall(".y")))),
    specialist = bind_rows(
      row("Specialist Coordinator", "Offense", "Offensive Passing Game Coordinator", op),
      row("Specialist Coach",       "Both",    "Pass Game Specialist",               op),
      row("Specialist Coordinator", "Offense", "Offensive Run Game Coordinator",     or),
      row("Specialist Coordinator", "Offense", "Run Game Specialist",                or),
      row("Specialist Coordinator", "Defense", "Defensive Passing Game Coordinator", dp),
      row("Specialist Coordinator", "Defense", "Pass Game Specialist",               dp),
      row("Specialist Coordinator", "Defense", "Defensive Run Game Coordinator",     dr),
      row("Specialist Coach",       "Both",    "Run Game Specialist",                dr)))
}

build_position_values <- function(position_group_oe) {
  position_group_oe %>%
    group_by(pos_group) %>%
    mutate(value = ((1 - percent_rank(Ratio)) * 3 + percent_rank(WAR_oe) * 2 + percent_rank(TeamValue)) / 6) %>%
    ungroup() %>%
    transmute(season, posteam = team_name, pos_group, value = percent_rank(value))
}
