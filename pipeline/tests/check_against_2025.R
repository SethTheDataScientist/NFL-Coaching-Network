# Regression test: the pipeline, run on the January 2026 inputs, should reproduce the outputs
# committed then (with the original expectations, `before_fix = TRUE`). Uses the committed versions from git, so it still works after an update.
#   Rscript pipeline/tests/check_against_2025.R
suppressPackageStartupMessages({library(tidyverse); library(readxl); library(igraph)})
options(readr.show_col_types = FALSE)
source("pipeline/functions_values.R"); source("pipeline/functions_network.R")
COMMIT <- "531f9e1"
old <- function(path) {
  f <- tempfile(fileext = paste0(".", tools::file_ext(path)))
  if (system2("git", c("show", shQuote(paste0(COMMIT, ":", path))), stdout = f) != 0) stop("git show failed: ", path)
  f
}
data_dir <- "R analysis Files/Data needed/"
report <- function(what, a, b) cat(sprintf("%-46s n=%-6d cor=%.5f  max diff=%.4g\n", what, sum(!is.na(a) & !is.na(b)),
                                           cor(a, b, use = "complete.obs"), max(abs(a - b), na.rm = TRUE)))

epa <- readRDS(old(paste0(data_dir, "EPA_data.rds"))); war <- readRDS(old(paste0(data_dir, "IndivWARData.rds")))
teams <- build_teams_epa_oe(epa, war, readRDS(old(paste0(data_dir, "scheme_df.rds"))), before_fix = TRUE)
t0 <- readRDS(old(paste0(data_dir, "teams_epa_oe.rds"))) %>% ungroup() %>% inner_join(teams, by = c("season", "posteam"), suffix = c("", ".new"))
for (m in setdiff(names(teams), c("season", "posteam"))) report(paste("team", m), t0[[m]], t0[[paste0(m, ".new")]])
pos <- build_position_group_oe(war, before_fix = TRUE)
p0 <- readRDS(old(paste0(data_dir, "position_group_oe.rds"))) %>% ungroup() %>% inner_join(pos, by = c("season", "team_name", "pos_group"), suffix = c("", ".new"))
for (m in c("WAR", "WAR_oe", "Ratio", "TeamValue")) report(paste("position", m), p0[[m]], p0[[paste0(m, ".new")]])

staff <- read_csv(old("Python Scrapers/nfl_staff_updated_OC.csv"), guess_max = Inf) %>% filter(Year <= 2025)
net <- build_network(staff)
c0 <- read_csv(old("Python Scrapers/costaff_df_v3.csv"), guess_max = Inf); e0 <- read_csv(old("Python Scrapers/edges_df_v3.csv")); n0 <- read_csv(old("Python Scrapers/nodes_v3.csv"))
cat("nodes identical:", identical(n0$coach, net$nodes$coach), "\n")
same <- function(a, b) nrow(a) == nrow(b) && all(map_lgl(names(b), ~ identical(as.character(a[[.x]]), as.character(b[[.x]]))))
cat("edges identical:", same(net$edges, e0), " costaff identical:", same(net$costaff, c0), "\n")

# January's HC scores used the hand-entered playoff sheet; use it here so only code changes show up.
pl <- read_excel(old(paste0(data_dir, "PlayoffResults.xlsm"))) %>%
  transmute(season = if_else(Season > 90, 1900, 2000) + Season,
            team = recode(team, LAR = "LA", LAX = "LAC", JET = "NYJ", OAK = "LV"),
            Value = as.numeric(factor(sub("^(AFC |NFC )", "", Result), levels = c("Wild Card Loser", "Divisional Loser", "Champ Loser", "Superbowl Loser", "Superbowl Winner"))) + 1,
            alive = FALSE)
cl <- read_excel(old(paste0(data_dir, "closeness_mapping_manual.xlsx")))
codes <- read_xlsx("C:/Users/sethl/OneDrive/Excel Files/Football/Data Csv/NFL Conversion Names.xlsm") %>% distinct(`Full Name`, Code)
hc <- build_hc_values(readRDS(old(paste0(data_dir, "CWOE.rds"))), pl)
pairs <- score_pairs(net, cl, codes, hc, build_role_values(select(t0, all_of(names(teams)))),
                     build_position_values(select(p0, all_of(names(pos)))), 2025)
cand <- score_candidates(pairs, cl)
k0 <- readRDS(old("Coaching Outputs/COACHING CANDIDATES.csv")) %>% inner_join(cand, by = "from_coach_id", suffix = c("", ".new"))
cat("candidates:", nrow(k0), "matched of", nrow(cand), " same pair counts:", mean(k0$count == k0$count.new), "\n")
for (m in c("PersonalValue", "MeanValue.x", "MaxValue.x", "OverallValue", "MeanValue.y", "CompositeValue")) {
  k0[[m]][!is.finite(k0[[m]])] <- NA; report(paste("candidate", m), k0[[m]], k0[[paste0(m, ".new")]]) }

app <- app_tables(net, cl)
for (f in c("centrality_measures", "influence_scores", "avg_downstream_overall", "avg_downstream_by_year")) {
  a <- read_csv(old(paste0("Network Vis/", f, ".csv"))); b <- app[[f]]
  key <- intersect(c("node_id", "coach_id", "from_coach_id", "year", "team"), names(b))
  j <- inner_join(a, b, by = key, suffix = c("", ".new"))
  cat(f, "rows", nrow(a), "->", nrow(b), "\n")
  for (m in intersect(c("betweenness_norm", "pagerank_norm", "eigenvector_norm", "Combined_influence_score", "total_oe_future_value"), names(b))) report(paste("  ", m), j[[m]], j[[paste0(m, ".new")]])
}
cs <- read_csv(old("Network Vis/community_summary.csv"))
cat("community rows:", sum(cs$Count), "->", sum(app$community_summary$Count), " promotions:", sum(cs$Total_oe_promotions), "->", sum(app$community_summary$Total_oe_promotions), "\n")

s0 <- read_csv("Coaching Outputs/staff_recommendations/Jesse Minter_staff_recommendations.csv")
s1 <- recommend_staff(prepare_staff_search(pairs, cl, 2025), "Jesse Minter")
cat("Minter staff: top picks matching", sum(paste(s0$position_key, s0$candidate_name) %in% paste(s1$position_key, s1$candidate_name)), "of", nrow(s0), "\n")
