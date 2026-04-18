# Flink Statement Cleanup Script Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a bash script to interactively clean up non-running Flink statements from Confluent Cloud compute pools.

**Architecture:** Single bash script that wraps Confluent CLI commands for listing pools/statements, filtering by status, and deleting with user confirmation.

**Tech Stack:** Bash, Confluent CLI

---

## File Structure

**Files to create:**
- `cleanup-flink-statements.sh` - Main script in project root
  - Responsibilities:
    - Check Confluent CLI prerequisites
    - Interactive compute pool selection
    - Statement discovery and filtering (COMPLETED, FAILED, STOPPED)
    - Confirmation and deletion with progress tracking

**Pattern:** Follows existing project scripts (`cleanup-schemas.sh`, `create-connector.sh`) for style and structure.

---

### Task 1: Create script skeleton with prerequisites check

**Files:**
- Create: `cleanup-flink-statements.sh`

- [ ] **Step 1: Create script file with shebang and header**

```bash
cat > cleanup-flink-statements.sh << 'EOF'
#!/bin/bash
# Script to clean up non-running Flink statements from Confluent Cloud compute pools

set -e  # Exit on error

EOF
```

- [ ] **Step 2: Make script executable**

Run: `chmod +x cleanup-flink-statements.sh`

- [ ] **Step 3: Add function to check confluent CLI exists**

```bash
cat >> cleanup-flink-statements.sh << 'EOF'

# Check if confluent CLI is installed
check_confluent_cli() {
    if ! command -v confluent &> /dev/null; then
        echo "Error: confluent CLI not found"
        echo "Please install it from: https://docs.confluent.io/confluent-cli/current/install.html"
        exit 1
    fi
}

EOF
```

- [ ] **Step 4: Add function to verify authentication**

```bash
cat >> cleanup-flink-statements.sh << 'EOF'

# Verify user is authenticated to Confluent Cloud
check_authentication() {
    echo "Checking Confluent Cloud authentication..."
    if ! confluent environment list &> /dev/null; then
        echo "Error: Not authenticated to Confluent Cloud"
        echo "Please run: confluent login"
        exit 1
    fi
    echo "✓ Authenticated"
}

EOF
```

- [ ] **Step 5: Add main function and call it**

```bash
cat >> cleanup-flink-statements.sh << 'EOF'

# Main script execution
main() {
    check_confluent_cli
    check_authentication
    
    echo ""
    echo "Flink Statement Cleanup - Ready to proceed"
}

main "$@"
EOF
```

- [ ] **Step 6: Test prerequisites check**

Run: `./cleanup-flink-statements.sh`

Expected output:
```
Checking Confluent Cloud authentication...
✓ Authenticated

Flink Statement Cleanup - Ready to proceed
```

- [ ] **Step 7: Commit**

```bash
git add cleanup-flink-statements.sh
git commit -m "feat: add Flink statement cleanup script skeleton with prerequisites check"
```

---

### Task 2: Implement compute pool listing and selection

**Files:**
- Modify: `cleanup-flink-statements.sh`

- [ ] **Step 1: Add function to list compute pools**

Add before the `main()` function:

```bash
# List all Flink compute pools and let user select one
select_compute_pool() {
    echo "" >&2
    echo "Fetching Flink compute pools..." >&2
    
    # Get list of compute pools
    local pools_output
    if ! pools_output=$(confluent flink compute-pool list -o json 2>&1); then
        echo "Error: Failed to list compute pools" >&2
        echo "$pools_output" >&2
        exit 1
    fi
    
    # Check if any pools exist
    if [ "$(echo "$pools_output" | jq '. | length')" -eq 0 ]; then
        echo "No Flink compute pools found in this environment" >&2
        exit 0
    fi
    
    # Parse pool IDs and names
    local pool_ids=($(echo "$pools_output" | jq -r '.[].id'))
    local pool_names=($(echo "$pools_output" | jq -r '.[].name'))
    
    # Display menu
    echo "" >&2
    echo "Available Flink Compute Pools:" >&2
    for i in "${!pool_ids[@]}"; do
        echo "$((i+1))) ${pool_ids[$i]} (${pool_names[$i]})" >&2
    done
    
    # Get user selection
    echo "" >&2
    read -p "Select compute pool (1-${#pool_ids[@]}): " selection
    
    # Validate selection
    if ! [[ "$selection" =~ ^[0-9]+$ ]] || [ "$selection" -lt 1 ] || [ "$selection" -gt "${#pool_ids[@]}" ]; then
        echo "Error: Invalid selection" >&2
        exit 1
    fi
    
    # Return selected pool ID (only this goes to stdout)
    local selected_pool_id="${pool_ids[$((selection-1))]}"
    echo "$selected_pool_id"
}
```

- [ ] **Step 2: Update main to call select_compute_pool**

Replace the main function:

```bash
# Main script execution
main() {
    check_confluent_cli
    check_authentication
    
    local pool_id
    pool_id=$(select_compute_pool)
    
    echo ""
    echo "Using compute pool: $pool_id"
}

main "$@"
```

- [ ] **Step 3: Test pool selection**

Run: `./cleanup-flink-statements.sh`

Expected: Lists pools, prompts for selection, displays selected pool

- [ ] **Step 4: Commit**

```bash
git add cleanup-flink-statements.sh
git commit -m "feat: add interactive compute pool selection"
```

---

### Task 3: Implement statement discovery and filtering

**Files:**
- Modify: `cleanup-flink-statements.sh`

- [ ] **Step 1: Add function to fetch and filter statements**

Add before the `main()` function:

```bash
# Fetch statements and filter for non-running ones
fetch_non_running_statements() {
    local pool_id=$1
    
    echo "" >&2
    echo "Fetching statements from pool $pool_id..." >&2
    
    # Get all statements
    local statements_output
    if ! statements_output=$(confluent flink statement list --compute-pool "$pool_id" -o json 2>&1); then
        echo "Error: Failed to list statements" >&2
        echo "$statements_output" >&2
        exit 1
    fi
    
    # Check if any statements exist
    if [ "$(echo "$statements_output" | jq '. | length')" -eq 0 ]; then
        echo "No statements found in this compute pool" >&2
        exit 0
    fi
    
    # Filter for COMPLETED, FAILED, STOPPED
    local filtered_statements
    filtered_statements=$(echo "$statements_output" | jq '[.[] | select(.status == "COMPLETED" or .status == "FAILED" or .status == "STOPPED")]')
    
    # Check if any non-running statements exist
    if [ "$(echo "$filtered_statements" | jq '. | length')" -eq 0 ]; then
        echo "No non-running statements found to clean up" >&2
        echo "All statements are either RUNNING or PENDING" >&2
        exit 0
    fi
    
    # Return filtered statements (only this goes to stdout)
    echo "$filtered_statements"
}
```

- [ ] **Step 2: Update main to fetch statements**

Replace the main function:

```bash
# Main script execution
main() {
    check_confluent_cli
    check_authentication
    
    local pool_id
    pool_id=$(select_compute_pool)
    
    local statements
    statements=$(fetch_non_running_statements "$pool_id")
    
    local count
    count=$(echo "$statements" | jq '. | length')
    
    echo ""
    echo "Found $count non-running statement(s)"
}

main "$@"
```

- [ ] **Step 3: Test statement fetching**

Run: `./cleanup-flink-statements.sh`

Expected: Lists pools, fetches statements, shows count of non-running statements

- [ ] **Step 4: Commit**

```bash
git add cleanup-flink-statements.sh
git commit -m "feat: add statement discovery and filtering"
```

---

### Task 4: Implement confirmation and deletion

**Files:**
- Modify: `cleanup-flink-statements.sh`

- [ ] **Step 1: Add function to display preview**

Add before the `main()` function:

```bash
# Display statements to be deleted
display_preview() {
    local statements=$1
    
    echo ""
    echo "Found $(echo "$statements" | jq '. | length') non-running statement(s) to delete:"
    echo ""
    printf "%-40s %-15s\n" "Statement Name" "Status"
    echo "--------------------------------------------------------"
    
    echo "$statements" | jq -r '.[] | [.name, .status] | @tsv' | while IFS=$'\t' read -r name status; do
        printf "%-40s %-15s\n" "$name" "$status"
    done
}
```

- [ ] **Step 2: Add function to get confirmation**

Add before the `main()` function:

```bash
# Get user confirmation to proceed with deletion
get_confirmation() {
    echo ""
    read -p "Do you want to delete these statements? (y/N): " confirmation
    
    case "$confirmation" in
        [yY]|[yY][eE][sS])
            return 0
            ;;
        *)
            echo "Cleanup cancelled"
            exit 0
            ;;
    esac
}
```

- [ ] **Step 3: Add function to delete statements**

Add before the `main()` function:

```bash
# Delete statements with progress tracking
delete_statements() {
    local pool_id=$1
    local statements=$2
    
    local success_count=0
    local failure_count=0
    local total_count
    total_count=$(echo "$statements" | jq '. | length')
    
    echo ""
    echo "Deleting statements..."
    
    echo "$statements" | jq -r '.[].name' | while read -r statement_name; do
        echo -n "Deleting $statement_name... "
        
        if confluent flink statement delete "$statement_name" --compute-pool "$pool_id" &> /dev/null; then
            echo "done"
            ((success_count++)) || true
        else
            echo "failed"
            ((failure_count++)) || true
        fi
    done
    
    # Note: Because of subshell from pipe, counters won't work correctly
    # Simpler approach: count again after deletion
    echo ""
    echo "Deletion complete"
    echo "Successfully deleted statements from pool $pool_id"
}
```

- [ ] **Step 4: Fix counter issue with alternative approach**

Replace the `delete_statements` function:

```bash
# Delete statements with progress tracking
delete_statements() {
    local pool_id=$1
    local statements=$2
    
    local success_count=0
    local failure_count=0
    
    echo ""
    echo "Deleting statements..."
    
    # Read statement names into array to avoid subshell counter issue
    local statement_names
    mapfile -t statement_names < <(echo "$statements" | jq -r '.[].name')
    
    for statement_name in "${statement_names[@]}"; do
        echo -n "Deleting $statement_name... "
        
        if confluent flink statement delete "$statement_name" --compute-pool "$pool_id" &> /dev/null; then
            echo "done"
            ((success_count++))
        else
            echo "failed"
            ((failure_count++))
        fi
    done
    
    echo ""
    if [ $failure_count -eq 0 ]; then
        echo "Successfully deleted $success_count statement(s)"
    else
        echo "Successfully deleted $success_count of $((success_count + failure_count)) statement(s) ($failure_count failed)"
    fi
}
```

- [ ] **Step 5: Update main to orchestrate full flow**

Replace the main function:

```bash
# Main script execution
main() {
    check_confluent_cli
    check_authentication
    
    local pool_id
    pool_id=$(select_compute_pool)
    
    local statements
    statements=$(fetch_non_running_statements "$pool_id")
    
    display_preview "$statements"
    get_confirmation
    delete_statements "$pool_id" "$statements"
}

main "$@"
```

- [ ] **Step 6: Test full flow (dry run without actual deletion)**

Comment out the actual delete command in `delete_statements` temporarily:

```bash
# if confluent flink statement delete "$statement_name" --compute-pool "$pool_id" &> /dev/null; then
if true; then  # Temporarily always succeed for testing
```

Run: `./cleanup-flink-statements.sh`

Expected: Full flow from pool selection through preview, confirmation prompt

- [ ] **Step 7: Restore actual delete command**

Uncomment the real delete command:

```bash
if confluent flink statement delete "$statement_name" --compute-pool "$pool_id" &> /dev/null; then
```

- [ ] **Step 8: Commit**

```bash
git add cleanup-flink-statements.sh
git commit -m "feat: add confirmation prompt and statement deletion with progress tracking"
```

---

### Task 5: Final polish and documentation

**Files:**
- Modify: `cleanup-flink-statements.sh`

- [ ] **Step 1: Add usage documentation at top of script**

Add after the shebang and before `set -e`:

```bash
# Script to clean up non-running Flink statements from Confluent Cloud compute pools
#
# Usage: ./cleanup-flink-statements.sh
#
# Prerequisites:
#   - Confluent CLI installed
#   - Authenticated to Confluent Cloud (run: confluent login)
#
# This script will:
#   1. List available Flink compute pools
#   2. Let you select a pool interactively
#   3. Show non-running statements (COMPLETED, FAILED, STOPPED)
#   4. Prompt for confirmation before deletion
#   5. Delete confirmed statements and show progress
```

- [ ] **Step 2: Test script end-to-end in real environment**

Manual test checklist:
1. Run without authentication: `confluent logout && ./cleanup-flink-statements.sh`
   - Expected: Error message about authentication
2. Authenticate: `confluent login`
3. Run in environment with no compute pools
   - Expected: "No Flink compute pools found" message
4. Run in environment with pools but no statements
   - Expected: "No statements found" message
5. Run in environment with only RUNNING statements
   - Expected: "No non-running statements found" message
6. Run in environment with non-running statements
   - Select pool, verify preview, decline deletion
   - Expected: "Cleanup cancelled"
7. Run again, confirm deletion
   - Expected: Statements deleted with progress messages

- [ ] **Step 3: Commit final version**

```bash
git add cleanup-flink-statements.sh
git commit -m "feat: add usage documentation and complete Flink statement cleanup script"
```

---

## Self-Review Checklist

**Spec coverage:**
- ✓ Bash script in project root: Task 1
- ✓ Check Confluent CLI and authentication: Task 1
- ✓ Interactive compute pool selection: Task 2
- ✓ Fetch and filter statements (COMPLETED, FAILED, STOPPED): Task 3
- ✓ Display preview: Task 4
- ✓ Confirmation prompt (default N): Task 4
- ✓ Delete with progress messages: Task 4
- ✓ Error handling: Throughout all tasks
- ✓ Success/failure summary: Task 4

**Placeholder scan:**
- No "TBD" or "TODO" items
- All code blocks are complete
- All commands have expected output described
- No vague "add error handling" without showing the code

**Type consistency:**
- Variable names: `pool_id`, `statements`, `statement_name` used consistently
- Function names match between definition and calls
- CLI command patterns consistent throughout

**Dependencies:**
- Task 2 depends on Task 1 (needs check functions)
- Task 3 depends on Task 2 (needs pool selection)
- Task 4 depends on Task 3 (needs statement fetching)
- Task 5 depends on all previous tasks

---

## Notes

- This script relies on `jq` for JSON parsing. The Confluent CLI typically has this as a dependency, but may need to be installed separately on some systems.
- The script uses `mapfile` (bash 4+) in Task 4 to avoid subshell counter issues.
- Error handling exits early when prerequisites aren't met or when no statements need cleanup.
- The script follows existing project patterns from `cleanup-schemas.sh` and `create-connector.sh`.
