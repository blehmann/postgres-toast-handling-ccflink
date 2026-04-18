#!/bin/bash
# Script to clean up non-running Flink statements from Confluent Cloud compute pools

set -e  # Exit on error

# Check if confluent CLI is installed
check_confluent_cli() {
    if ! command -v confluent &> /dev/null; then
        echo "Error: confluent CLI not found"
        echo "Please install it from: https://docs.confluent.io/confluent-cli/current/install.html"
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

# Main script execution
main() {
    check_confluent_cli
    check_authentication
    
    echo ""
    echo "Flink Statement Cleanup - Ready to proceed"
}

main "$@"
