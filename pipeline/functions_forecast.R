# Predicts each coach's next-season score, and rates coaches for a new job.
#
#  Forecast      = strength of the team and unit they work with + their own record against past
#                  expectations. Everyone is compared with what their situation predicted, so credit
#                  does not depend on having a good team or a senior title.
#  Hiring rating = the coach's own record only, pulled toward average when there is little of it.
#  Performance   = how well the unit itself will play (EPA and success rate; point margin for head
#                  coaches), for head coaches and coordinators who keep their job. Mostly the situation.
#
# Every season is rebuilt from data available at the time, so the past forecasts are honest tests.
# Scores are ranks within a season and job, on a normal scale (0 = league average).

DECAY  <- 0.85   # weight of a season relative to the one after it
SHRINK <- 3      # seasons of average results mixed into every record
RIDGE  <- 300
FIRST_CUTOFF <- 2012; FIRST_TEST <- 2017
# How much a season in each job says about the coach (head coach and coordinators = 1)
JOB_WEIGHT <- c(HC = 1, CO = 1, SP = .7, OL = .7, QB = .5, PO = .4)
SPECIALTIES <- c("Offensive Passing Game Coordinator", "Offensive Run Game Coordinator", "Pass Game Specialist",
                 "Defensive Passing Game Coordinator", "Defensive Run Game Coordinator", "Run Game Specialist")
JOB_LEVEL <- c("Head Coach" = 1, "Offensive Coordinator" = 2, "Defensive Coordinator" = 2, "Specialist Coordinator" = 3,
               "Position Coach - Offense" = 4, "Position Coach - Defense" = 4, "Specialist Coach" = 5)

# Every job each coach has held since 2011
coach_jobs <- function(net, codes) {
  net$costaff %>%
    filter(year >= 2011) %>%
    distinct(year, team, id = from_coach_id, role = from_role, sub = from_role_subcategory,
             pos = from_position_group, side = from_side) %>%
    mutate(role = split_coordinators(role, sub)) %>%
    left_join(codes, by = c("team" = "Full Name")) %>%
    left_join(net$nodes, by = c("id" = "coach_id"))
}

# Scores as they stood after season `cutoff` ------------------------------------------
seasons_as_of <- function(cutoff, jobs, epa, war, cwoe, schedule, scheme) {
  upto <- function(d) filter(ungroup(d), season <= cutoff)
  teams <- suppressMessages(build_teams_epa_oe(upto(epa), upto(war), upto(scheme)))
  rows <- filter(jobs, year <= cutoff)
  rows$value <- lookup_values(rows, build_hc_values(upto(cwoe), playoff_values(upto(schedule))),
                              build_role_values(teams), build_position_values(build_position_group_oe(upto(war))))
  rows <- rows %>% filter(!is.na(value), !is.na(Code)) %>%
    mutate(level = unname(JOB_LEVEL[role]),
           unit = case_when(level <= 2 ~ role, sub %in% SPECIALTIES ~ paste(side, sub), TRUE ~ pos))
  units <- rows %>% group_by(year, Code, unit) %>% summarise(value = mean(value), .groups = "drop") %>%
    group_by(year, unit) %>%
    mutate(z = if (n() >= 8) qnorm((rank(value) - .5) / n()) else qnorm(pmin(pmax(value, .02), .98))) %>% ungroup()
  # One row per coach and season: the most senior job
  rows %>% select(-value) %>% left_join(units, by = c("year", "Code", "unit")) %>%
    arrange(id, year, level) %>% distinct(id, year, .keep_all = TRUE) %>%
    left_join(units %>% transmute(year = year + 1, Code, unit, prior = z), by = c("year", "Code", "unit"))
}

team_strength <- function(epa, cwoe, schedule) {
  g <- schedule %>% filter(game_type == "REG", !is.na(result))
  diff <- bind_rows(transmute(g, season, team = home_team, m = result), transmute(g, season, team = away_team, m = -result)) %>%
    mutate(team = recode(team, OAK = "LV", SD = "LAC", STL = "LA")) %>%
    group_by(season, posteam = team) %>% summarise(diff = mean(m), .groups = "drop")
  season_epa(epa) %>% select(season, posteam, off = FinEPA.x, def = FinEPA.y) %>% mutate(def = -def) %>%
    left_join(cwoe %>% ungroup() %>% distinct(season, posteam, .keep_all = TRUE) %>%
                select(season, posteam, roster = RosterWAR, qb = QBWAR), by = c("season", "posteam")) %>%
    left_join(diff, by = c("season", "posteam")) %>%
    group_by(season) %>% mutate(across(c(off, def, roster, qb, diff), ~ as.numeric(scale(.x)))) %>% ungroup()
}

# What was known about the job before the season: the same team a year earlier
add_context <- function(d, strength) {
  d %>% left_join(strength %>% rename(year = season, Code = posteam) %>% mutate(year = year + 1), by = c("year", "Code")) %>%
    mutate(across(c(prior, off, def, roster, qb, diff), ~ coalesce(.x, 0)),
           own_side = case_when(side == "Offense" ~ off, side == "Defense" ~ def, TRUE ~ (off + def) / 2),
           qb = qb * (side != "Defense"),
           job = factor(case_when(level == 1 ~ "HC", level == 2 ~ "CO", level == 3 ~ "SP",
                                  unit %in% c("OL", "QB") ~ unit, TRUE ~ "PO"), names(JOB_WEIGHT)))
}
context_matrix <- function(d) model.matrix(~ 0 + prior + diff + own_side + roster + qb + job:(prior + own_side), d)

# Ridge regression. Coaches who share a unit share its result, so together they count once.
unit_weight <- function(d) 1 / ave(rep(1, nrow(d)), d$year, d$Code, d$unit, FUN = length)
fit_ridge <- function(X, y, w, penalty) {
  mu <- colSums(X * w) / sum(w); s <- sqrt(colSums(w * sweep(X, 2, mu)^2) / sum(w)); s[s < 1e-9] <- 1
  Z <- sweep(sweep(X, 2, mu), 2, s, "/"); my <- sum(w * y) / sum(w)
  list(b = drop(solve(crossprod(Z * sqrt(w)) + diag(penalty, ncol(Z)), crossprod(Z * w, y - my))), mu = mu, s = s, my = my)
}
predict_ridge <- function(m, X) drop(sweep(sweep(X, 2, m$mu), 2, m$s, "/") %*% m$b) + m$my

# Each coach's record as it stood after season `cutoff` -----------------------------------
coach_records <- function(rows, cutoff) {
  known <- rows$year > 2011                       # 2011 has no earlier season to set expectations
  X <- context_matrix(rows)
  m <- fit_ridge(X[known, ], rows$z[known], unit_weight(rows[known, ]), 30)
  rows %>%
    mutate(over = if_else(known, z - predict_ridge(m, X), NA_real_), w = DECAY^(cutoff - year) * JOB_WEIGHT[as.character(job)]) %>%
    group_by(id) %>%
    summarise(record = sum(w * z) / (sum(w) + SHRINK),
              vs_expected = sum(w * over, na.rm = TRUE) / (sum(w[!is.na(over)]) + SHRINK),
              seasons = n(), lead_seasons = sum(level <= 2), last = max(year), .groups = "drop") %>%
    filter(last == cutoff) %>% select(-last) %>%
    left_join(rows %>% filter(year == cutoff) %>% select(id, from_Code = Code, from_unit = unit, from_role = role), by = "id")
}

model_matrix <- function(d) cbind(context_matrix(d), vs_expected = d$vs_expected)

run_forecast <- function(net, codes, epa, war, cwoe, schedule, scheme, season) {
  strength <- team_strength(epa, cwoe, schedule)
  cutoffs <- FIRST_CUTOFF:season
  jobs <- coach_jobs(net, codes)
  epa <- epa %>% ungroup() %>% filter(Type == "Include all plays")
  as_of <- set_names(map(cutoffs, ~ add_context(seasons_as_of(.x, jobs, epa, war, cwoe, schedule, scheme), strength)), cutoffs)
  records <- set_names(map(cutoffs, ~ coach_records(as_of[[as.character(.x)]], .x)), cutoffs)
  # Pairs: what was known after one season, and what happened in the next
  pairs <- map_dfr(cutoffs[-1], ~ as_of[[as.character(.x)]] %>% filter(year == .x) %>%
                     inner_join(records[[as.character(.x - 1)]], by = "id")) %>%
    mutate(new_lead_job = level <= 2 & (Code != from_Code | unit != from_unit))
  fit <- function(d) fit_ridge(model_matrix(d), d$z, unit_weight(d), RIDGE)
  # Past forecasts: each season predicted from earlier seasons only
  history <- map_dfr(seq(FIRST_TEST, season), function(y) {
    test <- filter(pairs, year == y); test$forecast <- predict_ridge(fit(filter(pairs, year < y)), model_matrix(test)); test })
  # Next season, if the coach keeps the same job
  now <- as_of[[as.character(season)]] %>% filter(year == season)
  nxt <- now %>% transmute(id, coach, team, Code, role, sub, unit, side, level, year = season + 1, prior = z) %>%
    add_context(strength) %>% inner_join(records[[as.character(season)]], by = "id")
  nxt$forecast <- predict_ridge(fit(pairs), model_matrix(nxt))
  # Hiring rating, calibrated on everyone who started a new head coach or coordinator job
  hire <- lm(z ~ record, data = filter(pairs, new_lead_job))
  nxt$new_job <- predict(hire, nxt)
  units <- map_dfr(cutoffs, ~ as_of[[as.character(.x)]] %>% filter(year == .x, level <= 2) %>% distinct(year, Code, role, .keep_all = TRUE)) %>%
    select(year, Code, role, z)
  list(pairs = pairs, history = history, nxt = nxt, hire = hire, units = units)
}

# Performance forecast for head coaches and coordinators --------------------------------
PERF_RIDGE <- 100; PERF_FIRST_TEST <- 2016
SHORTLIST_TOP <- 10            # shortlist: this many by forecast at each job...
SHORTLIST_RECORD <- 2 / 3      # ...who are also in the top third on record vs expected

# Expects EPA data with the plain success rates swapped in (use_plain_success)
unit_success <- function(epa) {
  epa %>% ungroup() %>% filter(Type == "Include all plays") %>%
    group_by(year = season, Code = posteam) %>%
    summarise(so = mean(FinSuccessRate.x, na.rm = TRUE), sd = -mean(FinSuccessRate.y, na.rm = TRUE),
              pso = mean(FinPassSuccessRate.x, na.rm = TRUE), psd = -mean(FinPassSuccessRate.y, na.rm = TRUE), .groups = "drop") %>%
    group_by(year) %>% mutate(across(so:psd, ~ as.numeric(scale(.x)))) %>% ungroup()
}

run_performance <- function(f, epa, cwoe, schedule, season) {
  side <- function(role, off, def, both) case_when(role == "Offensive Coordinator" ~ off, role == "Defensive Coordinator" ~ def, TRUE ~ both)
  success <- unit_success(epa)
  add_success <- function(d) d %>% left_join(success %>% mutate(year = year + 1), by = c("year", "Code")) %>%
    mutate(success = coalesce(side(role, so, sd, (so + sd) / 2), 0), pass_success = coalesce(side(role, pso, psd, (pso + psd) / 2), 0)) %>%
    select(-(so:psd))
  result <- team_strength(epa, cwoe, schedule) %>% select(year = season, Code = posteam, off_now = off, def_now = def, diff_now = diff) %>%
    left_join(success, by = c("year", "Code"))
  leads <- f$pairs %>% filter(level <= 2) %>% add_success() %>% left_join(result, by = c("year", "Code")) %>%
    mutate(performance = side(role, (off_now + so) / 2, (def_now + sd) / 2, diff_now)) %>%
    group_by(year, role) %>% mutate(performance = as.numeric(scale(performance))) %>% ungroup()
  used <- apply(model_matrix(leads) != 0, 2, any)
  X <- function(d) {
    s <- as.matrix(d[c("success", "pass_success")])
    cbind(model_matrix(d)[, used], s, s * (d$role == "Offensive Coordinator"), s * (d$role == "Defensive Coordinator"))
  }
  fit <- function(d) fit_ridge(X(d), d$performance, rep(1, nrow(d)), PERF_RIDGE)
  flag <- function(d) d %>% group_by(year, role) %>%
    mutate(rank = min_rank(-forecast), strong_record = percent_rank(vs_expected) >= SHORTLIST_RECORD,
           shortlist = rank <= SHORTLIST_TOP & strong_record) %>% ungroup()
  history <- map_dfr(seq(PERF_FIRST_TEST, season), function(y) {
    test <- filter(leads, year == y); test$forecast <- predict_ridge(fit(filter(leads, year < y)), X(test)); test })
  nxt <- f$nxt %>% filter(level <= 2) %>% add_success()
  nxt$forecast <- predict_ridge(fit(leads), X(nxt))
  list(history = flag(history), nxt = flag(nxt), spread = sd(history$performance - history$forecast),
       leads = leads, add_success = add_success, matrix = X)
}

# How good each head coach, OC and DC opening was before every season since 2015, and next season:
# the performance forecast without anything about the coach. Each year uses earlier seasons only.
OPENINGS_FROM <- 2015
run_openings <- function(f, p, epa, cwoe, schedule, season) {
  strength <- team_strength(epa, cwoe, schedule)
  X <- function(d) { m <- p$matrix(d); m[, colnames(m) != "vs_expected"] }
  success <- unit_success(epa)
  results <- strength %>% rename(year = season, Code = posteam) %>% left_join(success, by = c("year", "Code")) %>%
    transmute(year, Code, `Head Coach` = diff, `Offensive Coordinator` = off + so, `Defensive Coordinator` = def + sd) %>%
    pivot_longer(-(year:Code), names_to = "role", values_to = "performance") %>%
    group_by(year, role) %>% mutate(performance = as.numeric(scale(performance)), finish = rank(-performance, ties.method = "min")) %>% ungroup()
  map_dfr(OPENINGS_FROM:(season + 1), function(y) {
    train <- filter(p$leads, year < y)
    d <- tidyr::crossing(Code = strength$posteam[strength$season == y - 1],
                         tibble(role = c("Head Coach", "Offensive Coordinator", "Defensive Coordinator"),
                                side = c("Both", "Offense", "Defense"), level = c(1, 2, 2))) %>%
      left_join(f$units %>% filter(year == y - 1) %>% select(Code, role, prior = z), by = c("Code", "role")) %>%
      mutate(unit = role, year = y, vs_expected = 0) %>% add_context(strength) %>% p$add_success()
    d$situation <- predict_ridge(fit_ridge(X(train), train$performance, rep(1, nrow(train)), PERF_RIDGE), X(d)); d }) %>%
    left_join(results, by = c("year", "Code", "role")) %>% select(year, Code, role, situation, performance, finish)
}

performance_tables <- function(p, season) {
  chance <- function(z) round(pnorm(z / p$spread), 3)
  this <- p$history %>% filter(year == season) %>% select(id, was = forecast, performance)
  list(
    performance_forecast = p$nxt %>% left_join(this, by = "id") %>% arrange(level, desc(role), rank) %>%
      transmute(Name = coach, team, job = role, rank_at_job = rank, chance_above_average = chance(forecast),
                shortlist, strong_record, record_vs_expected = round(vs_expected, 3),
                this_season_chance_was = chance(was), this_season_performance = round(pnorm(performance), 3)),
    performance_history = p$history %>% arrange(year, level, desc(role), rank) %>%
      transmute(season = year, Name = coach, team, job = role, rank_at_job = rank, chance_above_average = chance(forecast),
                shortlist, performance = round(pnorm(performance), 3)))
}

forecast_tables <- function(f, season) {
  pct <- function(z) round(pnorm(z), 3)
  actual <- f$history %>% filter(year == season) %>% select(id, forecast_was = forecast, actual = z)
  list(
    coach_forecast = f$nxt %>% left_join(actual, by = "id") %>%
      arrange(desc(new_job)) %>%
      transmute(Name = coach, team, role, sub, seasons_scored = seasons, lead_seasons,
                hiring_rating = round(100 * percent_rank(new_job)),
                chance_above_average_new_job = pct(new_job / sigma(f$hire)),
                next_score_same_job = pct(forecast),
                this_season_forecast = pct(forecast_was), this_season_actual = pct(actual),
                record_vs_expected = round(vs_expected, 3)),
    forecast_history = f$history %>% arrange(year, team, level, coach) %>%
      transmute(season = year, Name = coach, team, role, sub, forecast = pct(forecast), actual = pct(z),
                difference = round(actual - forecast, 3)))
}
