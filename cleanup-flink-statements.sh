#!/usr/bin/env bash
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
#   3. Show non-running statements (COMPLETED, FAILED, STOPPED) that are 7+ days old
#   4. Prompt for confirmation before deletion
#   5. Delete confirmed statements and show progress

set -e  # Exit on error

# Check if confluent CLI is installed
check_confluent_cli() {
    if ! command -v confluent &> /dev/null; then
        echo "Error: confluent CLI not found"
        echo "Please install it from: https://docs.confluent.io/confluent-cli/current/install.html"
        exit 1
    fi
}

# Check if jq is installed for JSON parsing
check_jq() {
    if ! command -v jq &> /dev/null; then
        echo "Error: jq not found"
        echo "Please install it: brew install jq (macOS) or apt-get install jq (Linux)"
        exit 1
    fi
}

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
    local pool_ids=()
    mapfile -t pool_ids < <(echo "$pools_output" | jq -r '.[].id')

    local pool_names=()
    mapfile -t pool_names < <(echo "$pools_output" | jq -r '.[].name')

    # Verify arrays have matching lengths
    if [ "${#pool_ids[@]}" -ne "${#pool_names[@]}" ]; then
        echo "Error: Inconsistent data from API" >&2
        exit 1
    fi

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

    # Get cloud and region for selected pool
    local selected_pool_id="${pool_ids[$((selection-1))]}"
    local pool_details
    if ! pool_details=$(confluent flink compute-pool describe "$selected_pool_id" -o json 2>&1); then
        echo "Error: Failed to get pool details" >&2
        echo "$pool_details" >&2
        exit 1
    fi

    local cloud
    cloud=$(echo "$pool_details" | jq -r '.cloud')
    local region
    region=$(echo "$pool_details" | jq -r '.region')

    # Return pool ID, cloud, and region (tab-separated, only this goes to stdout)
    echo -e "${selected_pool_id}\t${cloud}\t${region}"
}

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

    # Calculate cutoff timestamp (7 days ago)
    local cutoff_date
    cutoff_date=$(date -u -v-4d +"%Y-%m-%dT%H:%M:%SZ" 2>/dev/null || date -u -d "7 days ago" +"%Y-%m-%dT%H:%M:%SZ" 2>/dev/null)

    # Filter for COMPLETED, FAILED, STOPPED that are 7+ days old
    local filtered_statements
    filtered_statements=$(echo "$statements_output" | jq --arg cutoff "$cutoff_date" '[.[] | select((.status == "COMPLETED" or .status == "FAILED" or .status == "STOPPED") and .creation_date < $cutoff)]')

    # Check if any non-running statements exist
    if [ "$(echo "$filtered_statements" | jq '. | length')" -eq 0 ]; then
        echo "No non-running statements (7+ days old) found to clean up" >&2
        echo "All statements are either RUNNING, PENDING, or newer than 7 days" >&2
        exit 0
    fi

    # Return filtered statements (only this goes to stdout)
    echo "$filtered_statements"
}

# Display statements to be deleted
display_preview() {
    local statements=$1

    echo ""
    echo "Found $(echo "$statements" | jq '. | length') non-running statement(s) (7+ days old) to delete:"
    echo ""
    printf "%-40s %-15s %-20s\n" "Statement Name" "Status" "Age"
    echo "--------------------------------------------------------------------------------"

    echo "$statements" | jq -r '.[] | [.name, .status, .creation_date] | @tsv' | while IFS=$'\t' read -r name status timestamp; do
        local age
        if [ -n "$timestamp" ] && [ "$timestamp" != "null" ]; then
            local now_epoch
            now_epoch=$(date +%s)
            local ts_epoch
            ts_epoch=$(date -j -f "%Y-%m-%dT%H:%M:%SZ" "${timestamp%.*}Z" +%s 2>/dev/null || date -d "$timestamp" +%s 2>/dev/null)
            local diff_days=$(( (now_epoch - ts_epoch) / 86400 ))
            age="${diff_days} days"
        else
            age="unknown"
        fi
        printf "%-40s %-15s %-20s\n" "$name" "$status" "$age"
    done
}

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

# Delete statements with progress tracking
delete_statements() {
    local cloud=$1
    local region=$2
    local statements=$3

    local success_count=0
    local failure_count=0

    echo ""
    echo "Deleting statements..."

    # Read statement names into array to avoid subshell counter issue
    local statement_names
    mapfile -t statement_names < <(echo "$statements" | jq -r '.[].name')
    if [ "${#statement_names[@]}" -eq 0 ]; then
        echo "Error: Failed to extract statement names" >&2
        exit 1
    fi

    for statement_name in "${statement_names[@]}"; do
        echo -n "Deleting $statement_name... "

        if confluent flink statement delete "$statement_name" --cloud "$cloud" --region "$region" --force &> /dev/null; then
            echo "done"
            ((success_count++)) || true
        else
            echo "failed"
            ((failure_count++)) || true
        fi
    done

    echo ""
    if [ "${failure_count}" -eq 0 ]; then
        echo "Successfully deleted ${success_count} statement(s)"
    else
        echo "Successfully deleted ${success_count} of $((success_count + failure_count)) statement(s) (${failure_count} failed)"
    fi
}

# Main script execution
main() {
    check_confluent_cli
    check_jq
    check_authentication

    # Get pool details (pool_id, cloud, region)
    local pool_info
    pool_info=$(select_compute_pool)
    local pool_id cloud region
    IFS=$'\t' read -r pool_id cloud region <<< "$pool_info"

    local statements
    statements=$(fetch_non_running_statements "$pool_id")

    display_preview "$statements"
    get_confirmation
    delete_statements "$cloud" "$region" "$statements"
}

main "$@"
