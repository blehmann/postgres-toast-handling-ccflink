# Flink Statement Cleanup Script Design

**Date:** 2026-04-18  
**Status:** Approved

## Overview

A bash script to clean up non-running Flink statements from Confluent Cloud compute pools. The script provides an interactive interface for selecting a compute pool, discovering non-running statements, and deleting them with user confirmation.

## Purpose

Provide a simple, safe way to clean up completed, failed, or stopped Flink statements that accumulate over time in Confluent Cloud compute pools. This helps maintain a clean environment and reduces clutter when managing Flink workloads.

## Scope

**In scope:**
- Interactive compute pool selection from all available pools
- Discovery and filtering of statements with status: COMPLETED, FAILED, STOPPED
- Preview of statements to be deleted with confirmation prompt
- Deletion of confirmed statements
- Simple progress messages and error handling

**Out of scope:**
- Deleting RUNNING or PENDING statements (safety constraint)
- Bulk operations across multiple compute pools
- Advanced filtering (by date, name patterns, etc.)
- Detailed logging or log file output
- Dry-run mode (future enhancement if needed)

## Prerequisites

- Confluent CLI installed and available in PATH
- User authenticated via `confluent login` with appropriate permissions
- Active Confluent Cloud environment with Flink compute pools

## Design

### 1. Script Structure & Prerequisites

**File:** `cleanup-flink-statements.sh`  
**Location:** Project root (alongside existing `create-connector.sh` scripts)  
**Language:** Bash

**Initial validation:**
1. Check that `confluent` command exists (`command -v confluent`)
2. Verify user is authenticated by attempting to run a simple CLI command
3. If either check fails, exit with helpful error message

**No additional credentials required** - script relies on existing CLI authentication.

### 2. Interactive Compute Pool Selection

**Process:**
1. Execute `confluent flink compute-pool list` to retrieve all pools
2. Parse output to extract pool IDs and names
3. Display numbered menu to user:
   ```
   Available Flink Compute Pools:
   1) lfcp-abc123 (production-pool)
   2) lfcp-def456 (development-pool)
   3) lfcp-ghi789 (staging-pool)
   
   Select compute pool (1-3):
   ```
4. Read user input and validate (must be valid number in range)
5. Map selection to pool ID for subsequent operations

**Error handling:**
- No pools found: exit with message "No Flink compute pools found in this environment"
- Invalid selection (non-numeric or out of range): re-prompt user
- CLI command failure: exit with error from CLI

**Implementation notes:**
- Use array to store pool IDs for mapping numeric selection
- Simple text parsing with awk/grep to extract pool info from CLI output

### 3. Statement Discovery & Filtering

**Fetching statements:**
1. Execute `confluent flink statement list --compute-pool <pool-id>`
2. Parse CLI output to extract statement details (name/ID, status)
3. Filter for statements where status is: COMPLETED, FAILED, or STOPPED
4. Store matching statements in an array for preview and deletion

**Information captured per statement:**
- Statement name/ID (primary identifier for deletion)
- Status (for display in preview)
- Any additional metadata easily available from CLI output (e.g., creation time)

**Edge cases:**
- No statements exist in pool: exit with "No statements found in this compute pool"
- All statements are RUNNING/PENDING: exit with "No non-running statements found to clean up"
- CLI command failure: exit with error message

**Implementation notes:**
- Use grep to filter for target statuses: `grep -E "(COMPLETED|FAILED|STOPPED)"`
- Parse statement identifiers that will be used in delete commands

### 4. Confirmation & Deletion

**Preview display:**
1. Show table of statements to be deleted:
   ```
   Found 5 non-running statements to delete:
   
   Statement ID          Status
   ----------------------------------------
   statement-abc123      COMPLETED
   statement-def456      FAILED
   statement-ghi789      STOPPED
   statement-jkl012      COMPLETED
   statement-mno345      FAILED
   
   Do you want to delete these statements? (y/N):
   ```
2. Wait for user input (default to 'N' for safety)

**Deletion process:**
1. If user enters 'y' or 'yes' (case-insensitive):
   - Loop through each statement in the filtered list
   - Execute `confluent flink statement delete <statement-name> --compute-pool <pool-id>`
   - Print progress: "Deleting <statement-name>... done"
2. If user enters anything else ('n', 'no', empty, or any other input):
   - Print "Cleanup cancelled" and exit without deleting
3. After all deletions complete:
   - Print summary: "Successfully deleted X statements"

**Error handling during deletion:**
- If a delete command fails for a specific statement:
  - Print error message for that statement
  - Continue with remaining statements (don't abort entire operation)
  - Track failures
- At completion, report both success and failure counts if any failures occurred:
  - "Successfully deleted X of Y statements (Z failed)"

**Implementation notes:**
- Use case-insensitive comparison for 'y/yes' check
- Capture exit codes from delete commands to detect failures
- Maintain counters for success/failure reporting

## Success Criteria

1. Script successfully lists and allows selection of compute pools
2. Correctly identifies and filters non-running statements (COMPLETED, FAILED, STOPPED only)
3. Displays clear preview of what will be deleted
4. Requires explicit confirmation before deletion
5. Provides simple progress messages during deletion
6. Handles errors gracefully without crashing
7. Reports final success/failure summary

## Testing Approach

**Manual testing scenarios:**
1. Run with no authentication: verify error message
2. Run in environment with no compute pools: verify appropriate message
3. Select compute pool with no statements: verify appropriate message
4. Select compute pool with only RUNNING statements: verify appropriate message
5. Select compute pool with mixed statuses: verify only non-running shown in preview
6. Decline deletion at confirmation prompt: verify no statements deleted
7. Confirm deletion: verify statements are deleted and summary is accurate
8. Simulate delete failure (bad permissions): verify error handling and partial success reporting

## Future Enhancements (Out of Scope)

- Dry-run mode (`--dry-run` flag)
- Filter by statement age (e.g., only delete statements older than 7 days)
- Filter by name pattern (e.g., only delete statements matching "test-*")
- Batch mode for scripting (non-interactive with pool ID argument)
- Cleanup across all pools in environment
- Detailed logging to file

## Open Questions

None - design is complete and approved.
