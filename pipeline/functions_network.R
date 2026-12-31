# Builds the coach network and everything scored on it. Cleaned-up versions of
# "convert to network format.py", setup_final_df.R, "network analysis.R" and nfl_staff_builder.R.

NETWORK_ROLES <- c("Head Coach" = 1, "Coordinator" = 2, "Position Coach - Defense" = 3,
                   "Position Coach - Offense" = 3, "Specialist Coach" = 4)

# Nodes and edges -----------------------------------------------------------------
# Coach ids follow first appearance, and new seasons are appended, so ids never change.
build_network <- function(staff) {
  staff <- staff %>% filter(role_category %in% names(NETWORK_ROLES)) %>%
    mutate(level = unname(NETWORK_ROLES[role_category]))
  nodes <- staff %>% distinct(coach = Name) %>% mutate(coach_id = row_number())
  s <- staff %>% left_join(nodes, by = c("Name" = "coach")) %>%
    mutate(row = row_number()) %>% arrange(Team, Year, row) %>%
    select(team = Team, year = Year, id = coach_id, role = role_category, sub = role_subcategory,
           pos = position_group, side = side_of_ball, level)
  pairs <- inner_join(s, s, by = c("team", "year"), suffix = c(".f", ".t"), relationship = "many-to-many")
  costaff <- pairs %>% transmute(
    from_coach_id = id.f, to_coach_id = id.t, team, year,
    from_role = role.f, from_role_subcategory = sub.f, from_position_group = pos.f,
    to_role = role.t, to_role_subcategory = sub.t, to_position_group = pos.t,
    from_side = side.f, to_side = side.t)
  edges <- pairs %>%
    filter(level.f < level.t, role.f == "Head Coach" | side.f == side.t) %>%
    transmute(from_coach_id = id.f, to_coach_id = id.t, team, year, from_role = role.f, to_role = role.t,
              from_side = side.f, to_side = side.t, edge_weight = 1, edge_type = "hierarchical")
  list(nodes = nodes, edges = edges, costaff = costaff)
}

split_coordinators <- function(role, sub) {
  case_when(role == "Coordinator" & tolower(sub) == "offensive coordinator" ~ "Offensive Coordinator",
            role == "Coordinator" & tolower(sub) == "defensive coordinator" ~ "Defensive Coordinator",
            role == "Coordinator" ~ "Specialist Coordinator",
            TRUE ~ role)
}

# Value of each coach-season: head coach, coordinator, pass/run specialist, else position group
# (df needs year, Code, coach, role, sub, pos, side)
lookup_values <- function(df, hc_values, role_values, position_values) {
  df %>%
    transmute(year, Code, coach, role, sub, pos, sob = side) %>%
    left_join(hc_values %>% transmute(year = season, Code = posteam, coach, role = "Head Coach", v1 = value),
              by = c("year", "Code", "coach", "role")) %>%
    left_join(role_values$coordinator %>% rename(year = season, Code = posteam, v2 = value),
              by = c("year", "Code", "role")) %>%
    left_join(role_values$specialist %>% rename(year = season, Code = posteam, sob = side, v3 = value),
              by = c("year", "Code", "role", "sob", "sub")) %>%
    left_join(position_values %>% rename(year = season, Code = posteam, pos = pos_group, v4 = value),
              by = c("year", "Code", "pos")) %>%
    with(coalesce(v1, v2, v3, v4))
}

# Every pair of coaches on a staff, with both coaches' values that season --------------
score_pairs <- function(net, closeness_map, team_codes, hc_values, role_values, position_values,
                        season, decay = 0.05, first_season = 2011) {
  out <- net$costaff %>%
    filter(year >= first_season) %>%
    mutate(from_role = split_coordinators(from_role, from_role_subcategory),
           to_role   = split_coordinators(to_role, to_role_subcategory)) %>%
    left_join(closeness_map, by = c("from_role" = "role_category.x", "from_side" = "side_of_ball.x",
                                    "to_role" = "role_category.y", "to_side" = "side_of_ball.y")) %>%
    arrange(year, team, from_coach_id, mapping_id, desc(hierarchy)) %>%
    distinct(year, team, from_coach_id, mapping_id, .keep_all = TRUE) %>%
    rename(from_role.x = from_role, to_role.x = to_role) %>%
    left_join(net$nodes %>% rename(coach.x = coach), by = c("from_coach_id" = "coach_id")) %>%
    left_join(net$nodes %>% rename(coach.y = coach), by = c("to_coach_id" = "coach_id")) %>%
    left_join(team_codes, by = c("team" = "Full Name"))
  out$Value.x <- out %>% select(year, Code, coach = coach.x, role = from_role.x, sub = from_role_subcategory,
                                pos = from_position_group, side = from_side) %>%
    lookup_values(hc_values, role_values, position_values)
  out$Value.y <- out %>% select(year, Code, coach = coach.y, role = to_role.x, sub = to_role_subcategory,
                                pos = to_position_group, side = to_side) %>%
    lookup_values(hc_values, role_values, position_values)
  out %>% mutate(exp_decay = exp(-decay * (season - year)))
}

# Candidate scores ------------------------------------------------------------------
score_candidates <- function(pairs, closeness_map) {
  personal <- closeness_map %>%
    filter(role_category.y == "Head Coach") %>%
    mutate(closeness = if_else(role_category.x == "Head Coach", 0.8, closeness)) %>%
    select(role_category.x, side_of_ball.x, closeness.p = closeness)
  finite <- function(x) if_else(is.finite(x), x, NA_real_)
  pairs %>%
    left_join(personal, by = c("from_role.x" = "role_category.x", "from_side" = "side_of_ball.x"),
              relationship = "many-to-many") %>%
    # `closeness` is between the two coaches; it weights how much of the colleague's value counts
    mutate(own = Value.x * exp_decay, network = Value.y * closeness * exp_decay) %>%
    arrange(from_coach_id, desc(year)) %>%
    group_by(from_coach_id) %>%
    summarise(Name = first(coach.x), count = n(), last_team = first(team), last_year = first(year),
              last_role = first(from_role.x), last_subcat = first(from_role_subcategory),
              side_of_ball = first(from_side),
              PersonalValue = sum(own, na.rm = TRUE), MeanValue.x = mean(own, na.rm = TRUE),
              MaxValue.x = suppressWarnings(max(own, na.rm = TRUE)),
              OverallValue = sum(network, na.rm = TRUE), MeanValue.y = mean(network, na.rm = TRUE),
              MaxValue.y = suppressWarnings(max(network, na.rm = TRUE)), .groups = "drop") %>%
    mutate(across(c(MeanValue.x, MaxValue.x, MeanValue.y, MaxValue.y), finite),
           MeanValue.y = percent_rank(MeanValue.y),
           CompositeValue = (MeanValue.y * 2 + MeanValue.x + MaxValue.x * 3) / 6,
           # For OC and DC jobs: the coach's own results only. The network part did not help predict how new
           # coordinators do (backtest_forecast.R).
           CoordinatorScore = (MeanValue.x + MaxValue.x * 3) / 4)
}

filter_candidates <- function(candidates, season) {
  candidates %>%
    filter(count >= 15, last_year >= season - 1) %>%
    arrange(desc(CompositeValue)) %>%
    # rank among offensive coaches for OC jobs, defensive coaches for DC jobs
    group_by(side_of_ball) %>%
    mutate(CoordinatorRank = if_else(side_of_ball %in% c("Offense", "Defense"), min_rank(desc(CoordinatorScore)), NA)) %>% ungroup() %>%
    select(Name, last_team, last_year, last_role, last_subcat, side_of_ball, PersonalAverage = MeanValue.x,
           PersonalBest = MaxValue.x, NetworkAverage = MeanValue.y, CompositeValue, CoordinatorScore, CoordinatorRank,
           any_of("CompositeBeforeFix"))
}

# Streamlit app data (all seasons since 1980) -----------------------------------------
app_tables <- function(net, closeness_map) {
  nodes <- net$nodes
  role_level <- closeness_map %>%
    filter(role_category.y == "Head Coach") %>%
    select(role = role_category.x, side = side_of_ball.x, closeness) %>%
    bind_rows(tibble(role = "Coordinator", side = c("Offense", "Defense", "Both", "Special Teams"),
                     closeness = c(0.8, 0.8, 0.6, 0.6))) %>%
    distinct()

  # Centrality (seeded: the eigenvector solver starts from a random point)
  set.seed(42)
  g <- graph_from_data_frame(net$edges %>% select(from = from_coach_id, to = to_coach_id), directed = TRUE)
  top1 <- function(x) x / max(x, na.rm = TRUE)
  centrality <- tibble(
    node_id = as.numeric(V(g)$name), degree_in = degree(g, mode = "in"), degree_out = degree(g, mode = "out"),
    degree_total = degree(g), betweenness = betweenness(g, directed = TRUE, weights = NA),
    closeness_in = closeness(g, mode = "in", weights = NA), closeness_out = closeness(g, mode = "out", weights = NA),
    eigenvector = suppressWarnings(eigen_centrality(g, directed = TRUE, weights = NA)$vector),
    pagerank = page_rank(g, directed = TRUE)$vector) %>%
    arrange(desc(betweenness)) %>%
    left_join(nodes, by = c("node_id" = "coach_id")) %>%
    transmute(coach, node_id, degree_in, degree_out, degree_total,
              degree_in_norm = top1(degree_in), degree_out_norm = top1(degree_out),
              betweenness_norm = top1(betweenness), closeness_in_norm = top1(closeness_in),
              closeness_out_norm = top1(closeness_out), eigenvector_norm = top1(eigenvector),
              pagerank_norm = top1(pagerank))

  # Communities (seeded so reruns on the same data agree)
  set.seed(42)
  gc <- graph_from_data_frame(net$costaff %>% select(from_coach_id, to_coach_id), directed = FALSE,
                              vertices = nodes %>% select(coach_id))
  nodes$community <- as.integer(membership(cluster_louvain(gc))[as.character(nodes$coach_id)])

  # Each coach's best role from a season onward
  coach_years <- bind_rows(
    net$edges %>% distinct(coach_id = from_coach_id, year, role = from_role, side = from_side, team),
    net$edges %>% distinct(coach_id = to_coach_id, year, role = to_role, side = to_side, team)) %>%
    distinct(coach_id, year, role, side, .keep_all = TRUE) %>%
    arrange(coach_id, year) %>%
    left_join(role_level, by = c("role", "side"), relationship = "many-to-many") %>%
    group_by(coach_id) %>%
    mutate(max_future_value = rev(cummax(rev(coalesce(closeness, -Inf)))),
           max_future_value = if_else(is.finite(max_future_value), max_future_value, NA_real_)) %>%
    ungroup()

  with_promotion <- function(df) {
    df %>%
      left_join(coach_years %>% select(coach_id, team, year, to_max_future_value = max_future_value),
                by = c("to_coach_id" = "coach_id", "year", "team"), relationship = "many-to-many") %>%
      left_join(role_level, by = c("to_role" = "role", "to_side" = "side"), relationship = "many-to-many") %>%
      mutate(Over_current = to_max_future_value - closeness)
  }
  edges_max <- with_promotion(net$edges)
  one_per_year <- edges_max %>%
    arrange(from_coach_id, to_coach_id, year, desc(closeness)) %>%
    distinct(from_coach_id, to_coach_id, year, .keep_all = TRUE) %>%
    filter(from_coach_id != to_coach_id)
  labelled <- left_join(one_per_year, nodes, by = c("from_coach_id" = "coach_id"))

  by_year <- labelled %>%
    filter(from_role == "Head Coach") %>%
    group_by(from_coach_id, coach, community, team, year) %>%
    summarise(avg_max_future_value = mean(to_max_future_value, na.rm = TRUE),
              avg_oe_future_value = mean(Over_current, na.rm = TRUE),
              median_oe_future_value = median(Over_current, na.rm = TRUE),
              total_oe_future_value = sum(Over_current, na.rm = TRUE), num_reports = n(), .groups = "drop")
  overall <- labelled %>%
    arrange(desc(year)) %>%
    group_by(from_coach_id, coach, community) %>%
    summarise(last_team = first(team), last_year = first(year),
              avg_oe_future_value = mean(Over_current, na.rm = TRUE),
              median_oe_future_value = median(Over_current, na.rm = TRUE),
              total_oe_future_value = sum(Over_current, na.rm = TRUE), total_reports = n(),
              years_active = n_distinct(year), total_value_by_year = total_oe_future_value / years_active,
              .groups = "drop") %>%
    filter(total_reports >= 10)
  community_summary <- with_promotion(net$costaff) %>%
    left_join(nodes %>% select(coach_id, community), by = c("from_coach_id" = "coach_id")) %>%
    group_by(community) %>%
    summarise(Count = n(), Total_oe_promotions = sum(Over_current, na.rm = TRUE),
              Mean_oe_promotions = mean(Over_current, na.rm = TRUE))

  # Influence: credit flows from each report up to the boss (report -> boss edges), weighted by how
  # far the report's own assistants later rose. Only coaches who have had reports are listed.
  weighted <- one_per_year %>%
    left_join(overall %>% select(from_coach_id, total_oe_future_value), by = c("to_coach_id" = "from_coach_id")) %>%
    transmute(report = to_coach_id, boss = from_coach_id, weight = pmax(coalesce(total_oe_future_value, 0.1), 0))
  gi <- graph_from_data_frame(weighted, directed = TRUE)
  pr <- page_rank(gi, directed = TRUE, weights = E(gi)$weight, damping = 0.85)$vector
  ev <- tryCatch(suppressWarnings(eigen_centrality(gi, directed = TRUE, weights = E(gi)$weight,
                                                   options = list(maxiter = 10000))$vector),
                 error = function(e) { message("  eigenvector did not converge, using PageRank"); pr })
  latest <- coach_years %>% arrange(coach_id, desc(year)) %>% distinct(coach_id, .keep_all = TRUE) %>%
    select(coach_id, last_role = role, last_team = team, last_year = year)
  influence <- tibble(coach_id = as.integer(names(ev)), ev, pr) %>%
    filter(coach_id %in% weighted$boss) %>%
    mutate(Combined_influence_score = (pr / max(pr) * 2 + ev) / 3) %>%
    arrange(desc(Combined_influence_score)) %>%
    left_join(nodes %>% select(coach_id, coach), by = "coach_id") %>%
    left_join(latest, by = "coach_id") %>%
    select(coach_id, coach, last_role, last_team, last_year, Combined_influence_score)

  list(nodes_costaff = nodes %>% select(coach, coach_id, community),
       edges_df = net$edges %>% rename(from = from_coach_id, to = to_coach_id),
       centrality_measures = centrality, community_summary = community_summary,
       avg_downstream_by_year = by_year, avg_downstream_overall = overall, influence_scores = influence)
}

# Hypothetical staffs -------------------------------------------------------------------
# Same scoring as nfl_staff_builder.R; the shared graph is built once for all head coaches.
prepare_staff_search <- function(pairs, closeness_map, season) {
  first_active <- season - 1
  role_map <- closeness_map %>%
    filter(role_category.y == "Head Coach", side_of_ball.x != "Both" | role_category.x == "Head Coach") %>%
    select(role = role_category.x, side = side_of_ball.x, closeness)
  latest <- function(id, name, role, side, value) pairs %>%
    arrange(desc(year)) %>% distinct(.data[[id]], .keep_all = TRUE) %>% filter(year >= first_active) %>%
    transmute(coach_id = .data[[id]], coach_name = .data[[name]], current_role = .data[[role]],
              current_side = .data[[side]], coach_value = .data[[value]])
  coaches <- bind_rows(latest("from_coach_id", "coach.x", "from_role.x", "from_side", "Value.x"),
                       latest("to_coach_id", "coach.y", "to_role.x", "to_side", "Value.y")) %>%
    arrange(coach_id) %>% distinct(coach_id, .keep_all = TRUE)
  links <- pairs %>%
    filter(from_coach_id != to_coach_id, from_coach_id %in% coaches$coach_id, to_coach_id %in% coaches$coach_id) %>%
    group_by(a = pmin(from_coach_id, to_coach_id), b = pmax(from_coach_id, to_coach_id)) %>%
    summarise(years_together = n_distinct(year), .groups = "drop")

  # Which jobs each current job could move into: same level up to 0.4 higher, same side of the ball
  eligible <- coaches %>% distinct(current_role, current_side) %>% pmap_dfr(function(current_role, current_side) {
    now <- role_map %>% filter(role == current_role, side == current_side | side == "Both") %>% pull(closeness) %>% first()
    jobs <- if (is.na(now)) tibble(role = current_role, side = current_side) else role_map %>%
      filter(closeness >= now, closeness <= now + 0.4, current_side == "Both" | side == current_side | side == "Both") %>%
      distinct(role, side)
    mutate(jobs, current_role, current_side)
  })
  list(coaches = coaches, links = links, eligible = eligible, jobs = role_map %>% filter(role != "Head Coach"),
       graph = graph_from_data_frame(links %>% select(a, b), directed = FALSE, vertices = coaches))
}

recommend_staff <- function(search, head_coach, max_degree = 2, top_n = 5) {
  hc <- search$coaches %>% filter(coach_name == head_coach) %>% pull(coach_id) %>% first()
  if (is.na(hc)) return(NULL)
  d <- distances(search$graph, v = as.character(hc))[1, ]
  pool <- search$coaches %>%
    mutate(degree = d[as.character(coach_id)]) %>%
    filter(degree > 0, degree <= max_degree) %>%
    left_join(search$links %>% filter(a == hc | b == hc) %>%
                transmute(coach_id = if_else(a == hc, b, a), years_together), by = "coach_id") %>%
    mutate(years_together = coalesce(years_together, 0L),
           connection_score = coalesce(coach_value, 0.3) *
             case_when(years_together >= 4 ~ 2.5, years_together == 3 ~ 2, years_together == 2 ~ 1.5, TRUE ~ 1) *
             if_else(degree == 1, 1, 0.5))
  taken <- c(); out <- list()
  for (i in seq_len(nrow(search$jobs))) {
    job <- search$jobs[i, ]
    ok <- search$eligible %>% filter(role == job$role, side == job$side | job$side == "Both") %>%
      distinct(current_role, current_side)
    picks <- pool %>% filter(!coach_id %in% taken) %>% semi_join(ok, by = c("current_role", "current_side")) %>%
      arrange(desc(connection_score))
    if (!nrow(picks)) next
    taken <- c(taken, picks$coach_id[1])                 # the top pick fills this job
    out[[i]] <- picks %>% slice_head(n = top_n) %>%
      transmute(position_key = paste(job$role, job$side, sep = "_"), coach_id, candidate_name = coach_name,
                current_role, current_side, target_position = job$role, target_side = job$side,
                degree, years_together, coach_value, connection_score)
  }
  bind_rows(out) %>% arrange(position_key, desc(connection_score))
}

rank_staffs <- function(staffs) {
  bind_rows(staffs, .id = "target_hc") %>%
    group_by(target_hc, position_key) %>% slice_max(connection_score, n = 1, with_ties = FALSE) %>%
    group_by(target_hc) %>%
    summarise(total_positions = n(), avg_connection_score = mean(connection_score),
              median_connection_score = median(connection_score), avg_coach_value = mean(coach_value, na.rm = TRUE),
              avg_years_together = mean(years_together), pct_direct_connections = mean(degree == 1) * 100,
              pct_quality_candidates = mean(connection_score >= 0.5) * 100,
              total_years_experience = sum(years_together),
              top_3_avg_score = mean(sort(connection_score, decreasing = TRUE)[1:3]),
              coordinator_avg_score = mean(connection_score[str_detect(target_position, "Coordinator")]),
              .groups = "drop") %>%
    arrange(desc(avg_connection_score)) %>%
    mutate(overall_rank = row_number(), .before = 1)
}
