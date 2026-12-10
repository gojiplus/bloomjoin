check_common_key_join <- function(probe, lookup) {
  # Low overlap and more than 1,024 probes exercise the prefilter.
  x <- data.frame(k = probe, x_row = seq_along(probe))
  y <- data.frame(key = lookup, y_row = seq_along(lookup))
  by_x <- c(k = "key")
  by_y <- c(key = "k")

  for (type in c("inner", "right", "left", "semi", "anti")) {
    keep_lookup <- type %in% c("left", "semi", "anti")
    a <- if (keep_lookup) y else x
    b <- if (keep_lookup) x else y
    by <- if (keep_lookup) by_y else by_x
    actual <- bloom_join(a, b, by = by, type = type)
    reference_join <- getExportedValue("dplyr", paste0(type, "_join"))
    expected <- reference_join(a, b, by = by)

    testthat::expect_true(attr(actual, "bloom_metadata")$bloom_filter_used)
    testthat::expect_identical(strip_bloomjoin_attributes(actual), expected)
  }
}

test_that("durations expressed in minutes and seconds preserve join rows and payloads", {
  check_common_key_join(
    as.difftime(c(1:2047, NA), units = "mins"),
    as.difftime(c(60 * (1:32), 0, NA), units = "secs")
  )
})

test_that("dates match local midnight on both sides of a daylight-saving transition", {
  dates <- as.Date("2020-02-20") + 0:2047
  local_midnight <- as.POSIXct(as.character(dates[1:32]), tz = "America/Los_Angeles")
  check_common_key_join(dates, local_midnight)
})

test_that("64-bit and ordinary integers preserve join rows and payloads", {
  skip_if_not_installed("bit64")
  check_common_key_join(bit64::as.integer64(1:2048), 1:32)
})

test_that("matrix keys are compared by dplyr and scalar composite keys can still filter", {
  x <- data.frame(id = 1:2048, pair = I(cbind(1:2048, 2048:1)))
  y <- x[c(1:31, 99), , drop = FALSE]
  y$pair[1, 2] <- 0L

  for (by in list("pair", c("id", "pair"))) {
    actual <- bloom_join(x, y, by = by)
    expect_identical(strip_bloomjoin_attributes(actual), dplyr::inner_join(x, y, by = by))
    expect_identical(attr(actual, "bloom_metadata")$bloom_filter_used, "id" %in% by)
  }
})

test_that("incompatible scalar keys retain dplyr's join error", {
  x <- data.frame(id = 1:2048)
  y <- data.frame(id = letters)
  expect_error(bloom_join(x, y, by = "id"), class = "dplyr_error_join_incompatible_type")
})
