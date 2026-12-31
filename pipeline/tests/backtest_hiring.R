# Would the candidate rankings and result ranges have worked in past hiring cycles? Run from the project
# folder; takes about a minute. Every cycle is predicted from earlier cycles only.
# Writes hiring_accuracy.csv, hiring_class_review.csv and coordinator_success_accuracy.csv to "Coaching Outputs".
suppressPackageStartupMessages({library(tidyverse); library(readxl)})
for (f in c("values", "network", "forecast", "hiring")) source(paste0("pipeline/functions_", f, ".R"))
RANK_FROM <- 2014; RANGE_FROM <- 2019
main <- readLines("update_network.R")
eval(parse(text = main[seq(grep("^SHINY", main), grep("^TEAM_CODES", main))]))
epa <- readRDS(EPA_FILE); war <- readRDS(WAR_FILE); cwoe <- readRDS(HC_FILE); season <- max(cwoe$season)
epa <- use_plain_success(epa, load_success(epa, "pipeline/cache/success_rate.rds", refresh = FALSE))
games <- readRDS("pipeline/cache/schedule.rds"); schedule <- filter(games, season >= 2011)
codes <- read_xlsx(TEAM_CODES) %>% distinct(`Full Name`, Code)
staff <- c("Python Scrapers/nfl_staff_updated_OC.csv", list.files("Python Scrapers/staff_by_season", "^nfl_staff_\\d{4}\\.csv$", full.names = TRUE)) %>%
  map_dfr(~ read_csv(.x, col_types = cols(.default = "c", Year = "i"))) %>% filter(Year <= season)
h <- hiring_data(staff, codes, games, season)

# Rankings -----------------------------------------------------------------------------
one_job <- function(job) {
  rows <- hiring_rows(h, job)
  past <- function(which) { d <- rows[[which]]; X <- rows[[paste0("X_", which)]]
    map_dfr(RANK_FROM:season, function(y) { m <- fit_hiring(rows, which, y); k <- d$year == y; mutate(d[k, ], p = predict_logit(m, X[k, , drop = FALSE])) }) }
  # What the lists did before: best past results among coaches in jobs that supply at least 5% of hires
  paths <- map_dfr(RANK_FROM:season, function(y) h$hires %>% filter(.data$job == !!job, year < y, year >= y - 10, !from %in% c(NA, "Out of the NFL")) %>%
    count(from) %>% filter(n / sum(n) >= .05) %>% transmute(year = y, from, usual = TRUE))
  add_old <- function(d) d %>% left_join(paths, by = c("year", "from")) %>% mutate(old = results - 100 * is.na(usual))
  place <- function(d, by) d %>% group_by(across(all_of(by))) %>% mutate(new_rank = rank(-p, ties.method = "first"), old_rank = rank(-old, ties.method = "first")) %>% ungroup()
  any <- past("any") %>% add_old() %>% place("year")
  total <- h$hires %>% filter(.data$job == !!job, year >= RANK_FROM) %>% nrow()
  count <- function(d, n, total) tibble(top = c(1, 5, 10, 20), hires = total, new = map_dbl(top, ~ sum(d$new_rank[d$hit == 1] <= .x)), old = map_dbl(top, ~ sum(d$old_rank[d$hit == 1] <= .x)))
  out <- list(any = any, table = count(any, total = total) %>% mutate(list = paste(job, "- league-wide list"), .before = 1))
  if (job != "Head Coach") { t <- past("team") %>% add_old() %>% place(c("year", "opening"))
    out$team <- t
    out$table <- bind_rows(out$table, count(t, total = total) %>% mutate(list = paste(job, "- list for the team's head coach"), .before = 1)) }
  out
}
calibration <- function(d) d %>% mutate(band = cut(p, c(0, .02, .05, .1, .2, 1))) %>% group_by(band) %>% summarise(coaches = n(), predicted = mean(p), hired = mean(hit))

# Result ranges --------------------------------------------------------------------------
test_ranges <- function() {
  net <- build_network(staff); scheme <- readRDS("R analysis Files/Data needed/scheme_df.rds")
  f <- run_forecast(net, codes, epa, war, cwoe, schedule, scheme, season)
  openings <- run_openings(f, run_performance(f, epa, cwoe, schedule, season), epa, cwoe, schedule, season)
  d <- range_history(h, openings) %>% left_join(select(openings, year, Code, role, actual = finish), by = c("year", "Code", "role"))
  history <- map_dfr(RANGE_FROM:season, function(y) { test <- filter(d, year == y); with_coach <- predict_range(fit_range(filter(d, year < y), coach = TRUE), test)
    bind_cols(test, predict_range(fit_range(filter(d, year < y)), test)) %>% mutate(coach_middle = with_coach$middle, coach_spread = with_coach$spread) })
  list(openings = openings, history = history, model = fit_range(d, coach = TRUE), all = d)
}
work <- if (.Platform$OS.type == "windows") parallel::makePSOCKcluster(4) else parallel::makeForkCluster(4)
invisible(parallel::clusterCall(work, function() suppressPackageStartupMessages({library(tidyverse); library(readxl)})))
for (f in c("values", "network", "forecast", "hiring")) parallel::clusterCall(work, function(x) { source(x); NULL }, paste0("pipeline/functions_", f, ".R"))
parallel::clusterExport(work, setdiff(ls(), c("work", "main")))
results <- parallel::clusterApplyLB(work, list("ranges", "Offensive Coordinator", "Defensive Coordinator", "Head Coach"),
                                    function(x) if (x == "ranges") test_ranges() else one_job(x))
parallel::stopCluster(work)
ranges <- results[[1]]; jobs <- set_names(results[-1], c("Offensive Coordinator", "Defensive Coordinator", "Head Coach"))
if (exists("KEEP")) saveRDS(list(h = h, ranges = ranges, jobs = jobs), KEEP)

ranking <- map_dfr(jobs, "table"); cat("Actual hires", RANK_FROM, "to", season, "found in the top names\n"); print(as.data.frame(ranking))
iwalk(jobs, ~ { cat("\nChance of being hired,", .y, "\n"); print(calibration(.x$any)) })
q <- ranges$history
score <- function(middle, spread) mean(dnorm(q$performance, middle, spread, log = TRUE))
range_table <- q %>% mutate(job = role) %>% bind_rows(mutate(q, job = "All")) %>% group_by(job) %>%
  summarise(hires = n(), inside_half_range = mean(actual >= best50 & actual <= worst50), inside_80_range = mean(actual >= best80 & actual <= worst80),
            opening_vs_result = cor(situation, performance), half_range_width = median(worst50 - best50))
cat("\nResult ranges", RANGE_FROM, "to", season, "\n"); print(as.data.frame(range_table), digits = 2)
cat("Fit per hire (higher is better): league average", round(score(0, 1), 3), "| opening only (used)", round(score(q$middle, q$spread), 3),
    "| opening and coach", round(score(q$coach_middle, q$coach_spread), 3), "\n")
cat("Learned size of coach effects: record", round(ranges$model$tau_record, 3), " previous job", round(ranges$model$tau_from, 3), " noise", round(ranges$model$sigma, 2), "\n")

# Three-year success of coordinators: each cycle predicted from hires whose three years were already over
S <- success_history(h) %>% inner_join(h$history %>% select(year, Name, results, seasons, lead, hc, gap), by = c("year", "Name"))
traits <- function(d) cbind(success_matrix(d), results = d$results, seasons = log(d$seasons), lead = log1p(d$lead), was_hc = d$hc > 0, out = d$gap - 1) * 1
success <- map_dfr(2010:(season - SUCCESS_YEARS + 1), function(y) { a <- filter(S, year <= y - SUCCESS_YEARS); b <- filter(S, year == y)
  b %>% mutate(team_only = predict_success(fit_success(a, FALSE), b, FALSE), with_head_coach = predict_success(fit_success(a), b),
               with_candidate = predict_logit(fit_logit(traits(a), a$success, rep(1, nrow(a)), 10), traits(b))) })
cat("\nThree-year success of coordinators hired 2010 to", season - SUCCESS_YEARS + 1, "\n")
print(success %>% pivot_longer(team_only:with_candidate, names_to = "model", values_to = "p") %>% group_by(model) %>%
        summarise(hires = n(), fit_per_100 = 100 * mean(success * log(p) + (1 - success) * log(1 - p)), correlation = cor(p, success)) %>% as.data.frame(), digits = 3)
success_bands <- success %>% mutate(third = ntile(with_head_coach, 3)) %>% group_by(third) %>%
  summarise(hires = n(), predicted = mean(with_head_coach), succeeded = mean(success), beat_expectations = mean(over > 0), lasted = mean(lasted | moved_up))
print(as.data.frame(success_bands), digits = 2)
write_csv(success_bands %>% mutate(across(predicted:lasted, ~ round(.x, 3))), "Coaching Outputs/coordinator_success_accuracy.csv")
write_csv(ranking, "Coaching Outputs/hiring_accuracy.csv")

# Every hire: where the lists had them, the opening, the range and what happened
later <- function(k) ranges$openings %>% transmute(year = year - k, Code, role, "finish_year{k + 1}" := finish)
stayed <- function(k) h$jobs %>% filter(group %in% NEW_JOBS, !interim) %>% transmute(year = year - k, Code, Name, role = names(NEW_JOBS)[match(group, NEW_JOBS)], "in_job{k + 1}" := TRUE)
place <- imap_dfr(jobs, ~ .x$any %>% filter(hit == 1) %>% transmute(year, Name, role = .y, league_list_rank = new_rank))
team_place <- imap_dfr(jobs[1:2], ~ .x$team %>% filter(hit == 1) %>% transmute(year, Code, Name, role = .y, team_list_rank = new_rank, worked_with_head_coach = tie > 0))
review <- ranges$history %>% left_join(ranges$openings %>% group_by(year, role) %>% mutate(opening_rank = min_rank(-situation)) %>% ungroup() %>%
                                         select(year, Code, role, opening_rank), by = c("year", "Code", "role")) %>%
  left_join(place, by = c("year", "Name", "role")) %>% left_join(team_place, by = c("year", "Code", "Name", "role"))
for (k in 1:2) review <- review %>% left_join(later(k), by = c("year", "Code", "role")) %>% left_join(stayed(k), by = c("year", "Code", "Name", "role"))
review %>% arrange(desc(year), match(role, names(NEW_JOBS)), opening_rank) %>%
  transmute(cycle = year, job = role, coach = Name, team = Code, previous_job = from, league_list_rank, team_list_rank, worked_with_head_coach,
            opening_rank, likely_finish = likely, best_of_half = best50, worst_of_half = worst50, finish_year1 = actual,
            finish_year2 = if_else(coalesce(in_job2, FALSE), finish_year2, NA), finish_year3 = if_else(coalesce(in_job2 & in_job3, FALSE), finish_year3, NA)) %>%
  write_csv("Coaching Outputs/hiring_class_review.csv", na = "")
