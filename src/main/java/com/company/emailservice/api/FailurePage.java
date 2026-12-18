package com.company.emailservice.api;

import com.company.emailservice.status.StatusView;
import java.util.List;

/**
 * One page of a failures query.
 *
 * <p>There is no total. Counting every matching row would scan the whole window
 * on every poll. {@code items} is this page only, newest first. A page that comes
 * back full (as many rows as {@code size}) is the signal to ask for the next page.
 *
 * @param page zero-based page that was requested
 * @param size page size that was applied
 * @param items rows on this page, newest {@code updatedAt} first
 */
public record FailurePage(int page, int size, List<StatusView> items) {
}
