# Candidates for head coach, OC and DC jobs: who is likely to be hired, and the range of results
# to expect if they are.
#
#  Likelihood = learned from every hire since 2002: the coach's job, experience and recent results,
#               and for OC and DC jobs whether they have worked with the head coach before.
#  Range      = Bayesian, and set by the team they would join. Nothing known about a coach beforehand
#               (record, previous job, experience, ties) has improved it, so it is the same for every
#               candidate at an opening. backtest_hiring.R rechecks this.
#  Success    = chance an OC or DC lasts (or becomes a head coach) and beats expectations over three years.
#               It depends on the head coach they would work for, not on anything known about the candidate.

HIRES_FROM <- 2002; OUT_YEARS <- 6          # coaches stay in the pool this long after leaving the NFL
HIRE_DECAY <- 0.93                          # weight of a hiring cycle relative to the one after it
NEW_JOBS <- c("Head Coach" = "Head coach", "Offensive Coordinator" = "OC", "Defensive Coordinator" = "DC")
JOB_GROUPS <- c("Head coach", "OC", "DC", "Pass game coordinator", "QB coach", "Run game coordinator", "Line coach",
                "WR coach", "TE coach", "RB coach", "LB coach", "DB coach", "Other assistant")

# Each coach's main job each season, in plain groups
job_groups <- function(staff) {
  has <- function(x, pattern) str_detect(str_to_lower(coalesce(x, "")), pattern)
  staff %>% filter(role_category %in% names(NETWORK_ROLES)) %>%
    # aides listed under head coach, e.g. "Consultant to the head coach"
    filter(!(role_category == "Head Coach" & has(role_original, "to the head coach|head coach (admin|research)"))) %>%
    mutate(title = role_original, group = case_when(
      role_category == "Head Coach" ~ "Head coach",
      has(role_subcategory, "^offensive coordinator$") ~ "OC", has(role_subcategory, "^defensive coordinator$") ~ "DC",
      has(title, "pass(ing)? game") ~ "Pass game coordinator", has(title, "quarterback") ~ "QB coach",
      has(title, "run(ning)? game") ~ "Run game coordinator", has(title, "line") & !has(title, "backer") ~ "Line coach",
      has(title, "receiver") ~ "WR coach", has(title, "tight end") ~ "TE coach", has(title, "running back") ~ "RB coach",
      has(title, "linebacker") ~ "LB coach", has(title, "back|secondary|safet|corner") ~ "DB coach", TRUE ~ "Other assistant"),
      side = case_when(group == "Head coach" ~ "Both", group == "OC" ~ "Offense", group == "DC" ~ "Defense", TRUE ~ side_of_ball),
      interim = str_to_upper(is_interim) == "TRUE") %>%
    arrange(Year, match(group, JOB_GROUPS)) %>% distinct(Year, Name, .keep_all = TRUE) %>%
    select(year = Year, Name, Team, group, title, side, interim)
}

# Points scored, points allowed and margin, compared with the rest of the league that season
points_results <- function(games) {
  g <- games %>% filter(game_type == "REG", !is.na(result))
  bind_rows(transmute(g, year = season, Code = home_team, pf = home_score, pa = away_score),
            transmute(g, year = season, Code = away_team, pf = away_score, pa = home_score)) %>%
    mutate(Code = recode(Code, OAK = "LV", SD = "LAC", STL = "LA")) %>%
    group_by(year, Code) %>% summarise(off = mean(pf), def = -mean(pa), .groups = "drop") %>% mutate(net = off + def) %>%
    group_by(year) %>% mutate(across(off:net, ~ as.numeric(scale(.x)))) %>% ungroup()
}

# What was known about every coach before each season
coach_history <- function(jobs, years) {
  level <- case_when(jobs$group == "Head coach" ~ 1, jobs$group %in% c("OC", "DC") ~ 2, str_detect(jobs$group, "game coord") ~ 3, TRUE ~ 4)
  names <- unique(jobs$Name); id <- match(jobs$Name, names); zero <- numeric(length(names))
  s <- list(last = zero, Code = character(length(names)), group = character(length(names)), level = zero, seasons = zero, lead = zero,
            hc = zero, oc = zero, dc = zero, offense = zero, defense = zero, sum = zero, weight = zero, last_result = zero, last_margin = zero)
  out <- list()
  for (y in min(jobs$year):(max(years) - 1)) {
    r <- which(jobs$year == y); i <- id[r]; d <- jobs[r, ]
    s$sum <- s$sum * DECAY; s$weight <- s$weight * DECAY
    s$last[i] <- y; s$Code[i] <- d$Code; s$group[i] <- d$group; s$level[i] <- level[r]
    s$seasons[i] <- s$seasons[i] + 1; s$lead[i] <- s$lead[i] + (level[r] <= 2)
    for (k in c(hc = "Head coach", oc = "OC", dc = "DC")) { n <- names(NEW_JOBS)[NEW_JOBS == k]
      n <- c("Head Coach" = "hc", "Offensive Coordinator" = "oc", "Defensive Coordinator" = "dc")[[n]]
      s[[n]][i] <- s[[n]][i] + (d$group == k) }
    s$offense[i] <- s$offense[i] + (d$side %in% "Offense"); s$defense[i] <- s$defense[i] + (d$side %in% "Defense")
    ok <- !is.na(d$result); w <- c(1, 1, .7, .5)[level[r]]
    s$sum[i[ok]] <- s$sum[i[ok]] + (w * d$result)[ok]; s$weight[i[ok]] <- s$weight[i[ok]] + w[ok]
    s$last_result[i[ok]] <- d$result[ok]; s$last_margin[i[ok]] <- d$net[ok]
    if ((y + 1) %in% years) out[[as.character(y + 1)]] <- tibble(year = y + 1, Name = names, !!!s) %>% filter(last > y - OUT_YEARS)
  }
  bind_rows(out) %>% mutate(gap = year - last, from = if_else(gap > 1, "Out of the NFL", group),
                            results = sum / (weight + SHRINK), bg = if_else(offense >= defense, "Offense", "Defense")) %>% select(-sum, -weight)
}

# Everything the models need. `season` is the last season played; year season + 1 is the coming cycle.
hiring_data <- function(staff, codes, games, season) {
  jobs <- job_groups(staff) %>% filter(year <= season) %>% left_join(codes, by = c("Team" = "Full Name")) %>%
    left_join(points_results(games), by = c("year", "Code")) %>%
    mutate(result = case_when(side == "Offense" ~ off, side == "Defense" ~ def, TRUE ~ net))
  history <- coach_history(jobs, HIRES_FROM:(season + 1))
  hires <- jobs %>% filter(group %in% NEW_JOBS, !interim, year >= HIRES_FROM) %>%
    mutate(job = names(NEW_JOBS)[match(group, NEW_JOBS)]) %>% select(year, Name, Code, job, group) %>%
    left_join(history %>% select(year, Name, old_code = Code, old_group = group, gap, from, results, last_result), by = c("year", "Name")) %>%
    filter(is.na(from) | !(gap == 1 & old_code == Code & old_group == group)) %>% select(-group)
  bosses <- jobs %>% filter(group == "Head coach", !interim) %>% distinct(year, Code, .keep_all = TRUE) %>% select(year, Code, boss = Name)
  # Seasons each coach has spent on a staff with each past or present head coach
  staffs <- jobs %>% select(tie_year = year, Code, Name)
  ties <- staffs %>% filter(Name %in% bosses$boss | Name %in% jobs$Name[jobs$year == season & jobs$group %in% c("OC", "DC")]) %>%
    rename(boss = Name) %>% inner_join(staffs, by = c("tie_year", "Code"), relationship = "many-to-many") %>%
    filter(boss != Name) %>% select(boss, Name, tie_year)
  list(jobs = jobs, history = history, hires = hires, bosses = bosses, ties = ties, season = season, ratings = team_ratings(games))
}

# Logistic regression with ridge penalty (columns on a common scale)
fit_logit <- function(X, y, w, penalty = 3) {
  mu <- colMeans(X); s <- pmax(apply(X, 2, sd), .15)
  Z <- cbind(1, sweep(sweep(X, 2, mu), 2, s, "/")); P <- c(0, rep(penalty, ncol(X)))
  objective <- function(b) { e <- drop(Z %*% b); sum(w * (y * e - pmax(e, 0) - log1p(exp(-abs(e))))) - sum(P * b^2) / 2 }
  b <- c(qlogis(weighted.mean(y, w)), rep(0, ncol(X))); now <- objective(b)
  for (i in 1:60) {
    p <- plogis(drop(Z %*% b)); v <- w * p * (1 - p)
    move <- drop(solve(crossprod(Z * sqrt(v)) + diag(P + 1e-6), crossprod(Z, w * (y - p)) - P * b)); h <- 1
    while ((new <- objective(b + h * move)) < now && h > 1e-4) h <- h / 2
    b <- b + h * move
    if (new - now < 1e-6) return(list(b = b, mu = mu, s = s))
    now <- new
  }
  stop("The hiring model did not settle.")
}
predict_logit <- function(m, X) plogis(drop(cbind(1, sweep(sweep(X, 2, m$mu), 2, m$s, "/")) %*% m$b))

coach_features <- function(d, job) {
  was <- list("Head Coach" = d$hc, "Offensive Coordinator" = d$oc, "Defensive Coordinator" = d$dc)[[job]]
  out <- d$from == "Out of the NFL"
  cbind(sapply(c(setdiff(JOB_GROUPS, "Other assistant"), "Out of the NFL"), function(g) as.numeric(d$from == g)),
        experience = log(d$seasons), was_head_coach = d$hc > 0, had_this_job = was > 0, years_head_coach = pmin(d$hc, 6),
        out_lead = out & d$level <= 2, years_out = d$gap - 1,
        last_result = d$last_result * !out, lead_result = d$last_result * (d$level <= 2 & !out),
        last_margin = d$last_margin * !out, results = d$results)
}
tie_features <- function(d) cbind(worked_together = d$tie > 0, years_together = log1p(d$tie), together_last_year = d$recent,
                                  own_staff_boss_stays = d$here & !d$new_boss, own_staff_new_boss = d$here & d$new_boss,
                                  tie_and_lead = d$tie > 0 & d$level <= 2, tie_new_boss = d$tie > 0 & d$new_boss)

hire_pool <- function(h, job) h$history %>%
  filter(if (job == "Head Coach") TRUE else bg == c("Offensive Coordinator" = "Offense", "Defensive Coordinator" = "Defense")[[job]])

# Every candidate for every opening. `openings`: year, Code, boss, new_boss
add_ties <- function(h, openings, job) {
  d <- openings %>% mutate(opening = row_number()) %>%
    inner_join(hire_pool(h, job) %>% rename(old_code = Code), by = "year", relationship = "many-to-many") %>%
    filter(Name != boss, !(gap == 1 & old_code == coalesce(Code, "") & group == NEW_JOBS[[job]]))   # the coach who left is not a candidate
  together <- d %>% distinct(year, boss, Name) %>% inner_join(h$ties, by = c("boss", "Name"), relationship = "many-to-many") %>%
    filter(tie_year < year) %>% group_by(year, boss, Name) %>% summarise(tie = n(), recent = max(tie_year), .groups = "drop")
  d %>% left_join(together, by = c("year", "boss", "Name")) %>%
    mutate(tie = coalesce(tie, 0L), recent = coalesce(recent == year - 1, FALSE), here = coalesce(old_code == Code & gap == 1, FALSE))
}
past_openings <- function(h, job) {
  before <- h$bosses %>% transmute(year = year + 1, Code, old_boss = boss)
  h$hires %>% filter(.data$job == !!job, year > HIRES_FROM) %>% select(year, Code, hired = Name) %>%
    inner_join(h$bosses, by = c("year", "Code")) %>% left_join(before, by = c("year", "Code")) %>%
    mutate(new_boss = is.na(old_boss) | old_boss != boss) %>% select(-old_boss)
}

# Who gets hired: `any` = lands this job somewhere; `team` = is picked for one opening (OC and DC)
hiring_rows <- function(h, job) {
  any <- hire_pool(h, job) %>% left_join(h$hires %>% filter(.data$job == !!job) %>% distinct(year, Name) %>% mutate(hit = 1), by = c("year", "Name")) %>%
    mutate(hit = coalesce(hit, 0))
  team <- if (job != "Head Coach") add_ties(h, past_openings(h, job), job) %>% mutate(hit = as.numeric(Name == hired))
  list(any = any, X_any = coach_features(any, job) * 1, team = team,
       X_team = if (!is.null(team)) cbind(coach_features(team, job), tie_features(team)) * 1)
}
fit_hiring <- function(rows, which, before) {
  d <- rows[[which]]; X <- rows[[paste0("X_", which)]]; k <- d$year < before
  fit_logit(X[k, , drop = FALSE], d$hit[k], HIRE_DECAY^(before - 1 - d$year[k]))
}

# Range of results: Bayesian regression ----------------------------------------------------
# result = how good the opening is, by job. With coach = TRUE (used only for testing) it adds effects for
# the coach's record and previous job; how far they may move a prediction (tau) is learned from past hires.
range_design <- function(d, coach) {
  roles <- names(NEW_JOBS); r <- sapply(roles, function(x) as.numeric(d$role == x))
  if (!coach) return(list(X = cbind(r, r * d$situation), block = rep(c("job", "situation"), each = 3)))
  groups <- c(setdiff(JOB_GROUPS, "Other assistant"), "Out of the NFL")
  from <- do.call(cbind, lapply(roles, function(x) sapply(groups, function(g) as.numeric(d$role == x & d$from %in% g))))
  list(X = cbind(r, r * d$situation, r * d$results, from),
       block = rep(c("job", "situation", "record", "from"), c(3, 3, 3, ncol(from))))
}
fit_range <- function(d, coach = FALSE) {
  D <- range_design(d, coach); mean0 <- as.numeric(D$block == "situation"); y <- d$performance - drop(D$X %*% mean0)
  sds <- function(q) c(job = .3, situation = .3, record = exp(q[1]), from = exp(q[2]))[D$block]
  evidence <- function(q) { V <- D$X %*% (t(D$X) * sds(q)^2) + diag(exp(2 * q[3]), nrow(D$X)); U <- chol(V)
    # weak priors keep each effect size modest when the data say little
    -sum(log(diag(U))) - sum(backsolve(U, y, transpose = TRUE)^2) / 2 + dnorm(exp(q[1]), 0, .3, log = TRUE) + dnorm(exp(q[2]), 0, .2, log = TRUE) + q[1] + q[2] }
  q <- optim(c(log(.1), log(.1), log(.85)), function(q) -evidence(q), method = "BFGS")$par
  V <- solve(crossprod(D$X) / exp(2 * q[3]) + diag(1 / sds(q)^2))
  list(b = mean0 + drop(V %*% crossprod(D$X, y)) / exp(2 * q[3]), V = V, sigma = exp(q[3]),
       tau_record = exp(q[1]), tau_from = exp(q[2]), coach = coach)
}
predict_range <- function(m, d) {
  X <- range_design(d, m$coach)$X; middle <- drop(X %*% m$b); spread <- sqrt(m$sigma^2 + rowSums((X %*% m$V) * X))
  finish <- function(q) pmin(32, pmax(1, round(.5 + 32 * pnorm(-(middle + qnorm(q) * spread)))))
  tibble(middle, spread, likely = finish(.5), best50 = finish(.75), worst50 = finish(.25), best80 = finish(.9), worst80 = finish(.1),
         top10 = pnorm((middle - qnorm(22 / 32)) / spread), bottom10 = pnorm((qnorm(10 / 32) - middle) / spread))
}

# Situation and result for every past hire (situation judged from earlier seasons only)
range_history <- function(h, openings) h$hires %>% rename(role = job) %>%
  inner_join(openings %>% select(year, Code, role, situation, performance), by = c("year", "Code", "role")) %>%
  filter(!is.na(performance)) %>% mutate(across(c(results, last_result), ~ coalesce(.x, 0)), from = coalesce(from, "No NFL history"))

# Three-year success for coordinators ------------------------------------------------------
# Opponent-adjusted offense, defense and overall strength each season: points scored and allowed (`points`)
# and what betting lines expected, mostly late in the season (`market`)
team_ratings <- function(games) {
  rate <- function(d, home, away, w) {
    teams <- sort(unique(c(d$home_team, d$away_team))); n <- length(teams); w <- c(w, w)
    rows <- function(o, p, field) { m <- matrix(0, length(o), 2 * n + 2); i <- seq_along(o); m[, 1] <- 1; m[, 2] <- field
      m[cbind(i, 2 + match(o, teams))] <- 1; m[cbind(i, 2 + n + match(p, teams))] <- -1; m }
    X <- rbind(rows(d$home_team, d$away_team, .5), rows(d$away_team, d$home_team, -.5))
    b <- solve(crossprod(X * sqrt(w)) + diag(c(0, 0, rep(.5, 2 * n)) + 1e-8), crossprod(X * w, c(home, away)))
    tibble(Code = teams, Offense = b[2 + 1:n], Defense = b[2 + n + 1:n]) %>% mutate(Both = Offense + Defense) %>%
      pivot_longer(-Code, names_to = "side") }
  games %>% filter(game_type == "REG", !is.na(result), !is.na(spread_line), !is.na(total_line)) %>%
    mutate(across(c(home_team, away_team), ~ recode(.x, OAK = "LV", SD = "LAC", STL = "LA"))) %>% group_by(year = season) %>%
    group_modify(~ full_join(rate(.x, .x$home_score, .x$away_score, rep(1, nrow(.x))) %>% rename(points = value),
                             rate(.x, (.x$total_line + .x$spread_line) / 2, (.x$total_line - .x$spread_line) / 2, .8^(max(.x$week) - .x$week)) %>%
                               rename(market = value), by = c("Code", "side"))) %>%
    group_by(year, side) %>% mutate(across(c(points, market), ~ as.numeric(scale(.x)))) %>% ungroup()
}

# Result in the `k`th season after an opening, compared with what the team's previous season predicted
above_expected <- function(h, k) {
  h$ratings %>% transmute(year = year + 1, Code, side, points_before = points, market_before = market) %>%
    inner_join(h$ratings %>% transmute(year = year - k + 1, Code, side, points), by = c("year", "Code", "side")) %>%
    group_by(side) %>% mutate(over = residuals(lm(points ~ points_before + market_before))) %>% ungroup() %>% select(year, Code, side, over)
}

# Each head coach before a season: their teams' results against expectations (pulled toward average),
# seasons as a head coach, and whether they came up on the same side of the ball as the job
BOSS_SHRINK <- 2; SUCCESS_YEARS <- 3
boss_features <- function(h, d) {
  led <- h$jobs %>% filter(group == "Head coach") %>% select(boss = Name, led_year = year, Code) %>%
    left_join(above_expected(h, 1) %>% filter(side == "Both") %>% select(led_year = year, Code, over), by = c("led_year", "Code")) %>% select(-Code)
  before <- h$jobs %>% filter(group != "Head coach") %>% select(boss = Name, job_year = year, job_side = side)
  key <- d %>% distinct(year, boss)
  record <- key %>% inner_join(led, by = "boss", relationship = "many-to-many") %>% filter(led_year < year) %>%
    mutate(w = DECAY^(year - 1 - led_year) * !is.na(over)) %>% group_by(year, boss) %>%
    summarise(boss_record = sum(w * coalesce(over, 0)) / (sum(w) + BOSS_SHRINK), boss_seasons = n(), .groups = "drop")
  sides <- key %>% inner_join(before, by = "boss", relationship = "many-to-many") %>% filter(job_year < year) %>%
    group_by(year, boss) %>% summarise(Offense = mean(job_side == "Offense", na.rm = TRUE), Defense = mean(job_side == "Defense", na.rm = TRUE), .groups = "drop")
  d %>% left_join(record, by = c("year", "boss")) %>% left_join(sides, by = c("year", "boss")) %>%
    mutate(across(c(boss_record, boss_seasons), ~ coalesce(.x, 0)), boss_same_side = as.numeric(coalesce(if_else(side == "Offense", Offense, Defense), 0) > .5)) %>%
    select(-Offense, -Defense)
}
# `d`: year, Code (NA when the team is unknown), role, boss
success_features <- function(h, d) {
  d %>% mutate(side = if_else(role == "Offensive Coordinator", "Offense", "Defense")) %>%
    left_join(h$ratings %>% transmute(year = year + 1, Code, side, points, market), by = c("year", "Code", "side")) %>%
    mutate(across(c(points, market), ~ coalesce(.x, 0))) %>% boss_features(h, .)
}
success_matrix <- function(d, boss = TRUE) cbind(oc = d$role == "Offensive Coordinator", points = d$points, market = d$market,
  if (boss) cbind(record = d$boss_record, seasons = log1p(d$boss_seasons), same_side = d$boss_same_side)) * 1

success_history <- function(h) {
  d <- h$hires %>% filter(job != "Head Coach", !is.na(from), year <= h$season - SUCCESS_YEARS + 1) %>% select(year, Name, Code, role = job) %>%
    inner_join(h$bosses, by = c("year", "Code")) %>% success_features(h, .)
  held <- h$jobs %>% filter(group %in% c("OC", "DC")) %>% select(year, Code, Name, side)
  promoted <- h$jobs %>% filter(group == "Head coach", !interim) %>% select(Name, hc_year = year)
  years <- map_dfr(seq_len(SUCCESS_YEARS), ~ held %>% mutate(year = year - .x + 1, k = .x) %>% inner_join(above_expected(h, .x), by = c("year", "Code", "side"))) %>%
    group_by(year, Code, Name, side) %>% summarise(over = mean(over), lasted = any(k == SUCCESS_YEARS), .groups = "drop")
  moved_up <- d %>% select(year, Name) %>% inner_join(promoted, by = "Name", relationship = "many-to-many") %>%
    filter(hc_year > year, hc_year < year + SUCCESS_YEARS) %>% distinct(year, Name) %>% mutate(moved_up = TRUE)
  d %>% inner_join(years, by = c("year", "Code", "Name", "side")) %>% left_join(moved_up, by = c("year", "Name")) %>%
    mutate(moved_up = coalesce(moved_up, FALSE), success = as.numeric((lasted | moved_up) & over > 0))
}
fit_success <- function(d, boss = TRUE) fit_logit(success_matrix(d, boss), d$success, rep(1, nrow(d)), penalty = 10)
predict_success <- function(m, d, boss = TRUE) predict_logit(m, success_matrix(d, boss))

# Tables --------------------------------------------------------------------------------------
TOP_LISTED <- 60; FITS_LISTED <- 12; HOPEFUL_HEAD_COACHES <- 15

run_hiring <- function(h, openings) {
  rows <- set_names(map(names(NEW_JOBS), ~ hiring_rows(h, .x)), names(NEW_JOBS))
  list(any = map(rows, ~ fit_hiring(.x, "any", h$season + 1)), team = map(rows[-1], ~ fit_hiring(.x, "team", h$season + 1)),
       range = fit_range(range_history(h, openings)), success = fit_success(success_history(h)), openings = openings)
}

hiring_tables <- function(h, m) {
  year <- h$season + 1
  r3 <- function(x) round(x, 3)
  now <- h$jobs %>% filter(year == h$season) %>% select(Name, title)
  likely <- map_dfr(names(NEW_JOBS), function(job) {
    d <- hire_pool(h, job) %>% filter(year == !!year); d$chance_hired <- predict_logit(m$any[[job]], coach_features(d, job) * 1)
    d %>% arrange(desc(chance_hired)) %>% mutate(role = job, rank = row_number()) }) %>% filter(rank <= TOP_LISTED)
  candidates <- likely %>% left_join(now, by = "Name") %>%
    transmute(job = role, rank, tier = ceiling(rank / 20), Name, last_team = Code,
              last_season = last, last_job = group, title, seasons, seasons_head_coach = hc, seasons_oc = oc, seasons_dc = dc)

  # OC and DC candidates for each current head coach, and for the likeliest new head coaches
  bosses <- bind_rows(
    h$bosses %>% filter(year == h$season) %>% transmute(year = !!year, Code, boss, new_boss = FALSE),
    candidates %>% filter(job == "Head Coach", last_job != "Head coach" | last_season < h$season) %>% head(HOPEFUL_HEAD_COACHES) %>%
      transmute(year = !!year, Code = NA_character_, boss = Name, new_boss = TRUE))
  next_year <- m$openings %>% filter(year == !!year)
  fits <- map_dfr(names(NEW_JOBS)[-1], function(job) {
    d <- add_ties(h, bosses, job); d$p <- predict_logit(m$team[[job]], cbind(coach_features(d, job), tie_features(d)) * 1)
    d %>% group_by(boss) %>% mutate(share = p / sum(p), rank = min_rank(-p)) %>% ungroup() %>% filter(rank <= FITS_LISTED) %>% mutate(role = job) }) %>%
    left_join(next_year %>% select(Code, role, situation), by = c("Code", "role"))
  # A new head coach's team is unknown, so no range for those
  ranges <- predict_range(m$range, mutate(fits, situation = coalesce(situation, 0))); ranges[is.na(fits$situation), ] <- NA
  success <- function(d) r3(predict_success(m$success, success_features(h, d)))
  fits$success <- success(fits %>% select(year, Code, role, boss))
  coordinator_fits <- fits %>% transmute(team = Code, head_coach = boss, if_hired_as_head_coach = new_boss, job = role, rank, Name, last_team = old_code,
      last_season = last, last_job = group, seasons_together = tie, on_staff_now = here, share_of_likelihood = r3(share), three_year_success = success) %>%
    bind_cols(ranges %>% transmute(likely_finish = likely, best_of_half = best50, worst_of_half = worst50)) %>%
    arrange(if_hired_as_head_coach, team, head_coach, job, rank)

  open <- bind_cols(next_year, predict_range(m$range, next_year)) %>%
    left_join(h$bosses %>% filter(year == h$season) %>% select(Code, boss), by = "Code")
  coordinator <- open$role != "Head Coach" & !is.na(open$boss)
  open$success <- NA_real_; open$success[coordinator] <- success(open[coordinator, c("year", "Code", "role", "boss")])
  list(new_job_candidates = candidates, coordinator_fits = coordinator_fits,
       new_job_openings = open %>% group_by(role) %>% mutate(rank = min_rank(-middle)) %>% ungroup() %>%
         arrange(match(role, names(NEW_JOBS)), rank) %>%
         transmute(job = role, rank, team = Code, likely_finish = likely, best_of_half = best50, worst_of_half = worst50, best_80 = best80,
                   worst_80 = worst80, chance_top10 = r3(top10), chance_bottom10 = r3(bottom10),
                   three_year_success = success, if_head_coach_stays = if_else(role != "Head Coach", boss, NA)))
}
