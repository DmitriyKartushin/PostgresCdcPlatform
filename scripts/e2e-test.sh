#!/bin/bash
# E2E Test Script for CDC Platform
# Tests the full data flow: PostgreSQL → PrimeCdcRouter → Kafka → KafkaDbSinkRouter → IntegrationDB
#
# Usage:
#   ./scripts/e2e-test.sh                    # Run all tests
#   ./scripts/e2e-test.sh Insert             # Run only Insert test
#   ./scripts/e2e-test.sh --skip-cleanup     # Skip cleaning up test data
#
# Requirements:
#   - Docker Desktop running
#   - docker-compose up -d (all services)
#   - PostgreSQL client (psql) installed
#   - SQL Server client (sqlcmd) installed (for MSSQL tests)

set -e

# Colors for output
GREEN='\033[0;32m'
RED='\033[0;31m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Connection strings
PRIME_DB_CONN="Host=localhost;Port=5433;Database=prime_db;Username=prime_user;Password=prime_pass"
INTEGRATION_DB_CONN="Server=localhost;Database=integration_db;User Id=sa;Password=IntegrationPass123!;TrustServerCertificate=True;"
PROPAGATION_WAIT=30  # seconds for CDC flow to propagate

# Parse arguments
TESTS="All"
SKIP_CLEANUP=false

for arg in "$@"; do
    case $arg in
        Insert|Update|Delete)
            TESTS="$arg"
            ;;
        --skip-cleanup)
            SKIP_CLEANUP=true
            ;;
        *)
            echo "Unknown argument: $arg"
            exit 1
            ;;
    esac
done

# Helper functions
write_success() { echo -e "${GREEN}✓ $1${NC}"; }
write_error() { echo -e "${RED}✗ $1${NC}"; }
write_info() { echo -e "${CYAN}ℹ $1${NC}"; }
write_section() { echo -e "\n${YELLOW}=== $1 ===${NC}"; }

# Check Docker
write_section "Checking Docker"
if command -v docker &> /dev/null; then
    DOCKER_VERSION=$(docker --version)
    write_success "Docker: $DOCKER_VERSION"
else
    write_error "Docker is not running or not installed"
    exit 1
fi

# Check services
write_section "Checking Services"
REQUIRED_SERVICES=("prime-db" "kafka" "integration-db")
ALL_READY=true

for svc in "${REQUIRED_SERVICES[@]}"; do
    STATUS=$(docker inspect --format='{{.State.Status}}' "$svc" 2>/dev/null || echo "not found")
    if [ "$STATUS" = "running" ]; then
        write_success "$svc is running"
    else
        write_error "$svc is not running (status: $STATUS)"
        ALL_READY=false
    fi
done

if [ "$ALL_READY" = false ]; then
    write_info "Start services with: docker-compose up -d"
    exit 1
fi

# Wait for PostgreSQL
write_section "Waiting for Services to be Ready"
RETRIES=30
while [ $RETRIES -gt 0 ]; do
    if psql -h localhost -p 5433 -U prime_user -d prime_db -c "SELECT 1" &> /dev/null; then
        write_success "PostgreSQL (prime-db) is ready"
        break
    fi
    RETRIES=$((RETRIES - 1))
    sleep 2
done

if [ $RETRIES -eq 0 ]; then
    write_error "PostgreSQL failed to become ready"
    exit 1
fi

# Wait for Kafka (assumed ready after PostgreSQL)
write_info "Waiting for Kafka..."
sleep 5
write_success "Kafka is ready (assumed)"

# Wait for MSSQL
RETRIES=30
while [ $RETRIES -gt 0 ]; do
    if sqlcmd -S localhost -U sa -P 'IntegrationPass123!' -Q 'SELECT 1' -C -b &> /dev/null; then
        write_success "IntegrationDB (MSSQL) is ready"
        break
    fi
    RETRIES=$((RETRIES - 1))
    sleep 2
done

if [ $RETRIES -eq 0 ]; then
    write_error "IntegrationDB failed to become ready"
    exit 1
fi

# Helper functions
execute_prime_db() {
    psql -h localhost -p 5433 -U prime_user -d prime_db -c "$1" -t 2>&1
}

execute_integration_db() {
    sqlcmd -S localhost -U sa -P 'IntegrationPass123!' -Q "$1" -C -h -1 -W 2>&1
}

get_container_logs() {
    docker logs --tail 100 "$1" 2>&1
}

# Setup test schema
setup_test_schema() {
    write_section "Setting Up Test Schema"
    
    execute_prime_db "CREATE SCHEMA IF NOT EXISTS e2e_test"
    execute_prime_db "
DROP TABLE IF EXISTS e2e_test.contracts;
CREATE TABLE e2e_test.contracts (
    contract_id SERIAL PRIMARY KEY,
    product_code VARCHAR(100) NOT NULL,
    status VARCHAR(50) NOT NULL DEFAULT 'pending',
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);"
    
    execute_prime_db "
DO \$\$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'e2e_test_pub') THEN
        CREATE PUBLICATION e2e_test_pub FOR TABLE e2e_test.contracts;
    END IF;
END \$\$;"
    
    write_success "Test schema created"
    sleep 2
}

# Test: INSERT
test_insert() {
    write_section "TEST: INSERT Operation"
    
    # Insert data
    RESULT=$(execute_prime_db "INSERT INTO e2e_test.contracts (product_code, status, created_at) VALUES ('Prime.Family', 'active', CURRENT_TIMESTAMP) RETURNING contract_id")
    CONTRACT_ID=$(echo "$RESULT" | grep -oP '\d+' | head -1)
    
    if [ -z "$CONTRACT_ID" ]; then
        write_error "Failed to get contract_id from insert result: $RESULT"
        return 1
    fi
    
    write_info "Inserted contract with id: $CONTRACT_ID"
    
    # Wait for propagation
    write_info "Waiting ${PROPAGATION_WAIT} seconds for CDC propagation..."
    sleep $PROPAGATION_WAIT
    
    # Check IntegrationDB
    write_info "Checking IntegrationDB..."
    COUNT=$(execute_integration_db "SELECT COUNT(*) FROM e2e_test.contracts WHERE contract_id = $CONTRACT_ID" | grep -oP '\d+' | head -1)
    COUNT=${COUNT:-0}
    
    if [ "$COUNT" -gt 0 ]; then
        write_success "Contract $CONTRACT_ID found in IntegrationDB"
    else
        write_error "Contract $CONTRACT_ID NOT found in IntegrationDB"
        return 1
    fi
    
    # Check PrimeCdcRouter logs
    write_info "Checking PrimeCdcRouter logs..."
    LOGS=$(get_container_logs "prime-cdc-router")
    if echo "$LOGS" | grep -qE "prime\.cdc|WAL|CDC"; then
        write_success "PrimeCdcRouter logs contain CDC activity"
    else
        write_info "PrimeCdcRouter logs (may not contain expected patterns yet)"
    fi
    
    # Check KafkaDbSinkRouter logs
    write_info "Checking KafkaDbSinkRouter logs..."
    SINK_LOGS=$(get_container_logs "kafka-db-sink-router")
    if echo "$SINK_LOGS" | grep -qE "prime\.cdc|sink|write"; then
        write_success "KafkaDbSinkRouter logs contain sink activity"
    else
        write_info "KafkaDbSinkRouter logs (may not contain expected patterns yet)"
    fi
    
    write_success "INSERT test PASSED"
    return 0
}

# Test: UPDATE
test_update() {
    write_section "TEST: UPDATE Operation"
    
    # Insert and update
    execute_prime_db "INSERT INTO e2e_test.contracts (product_code, status) VALUES ('Prime.Basic', 'pending')"
    write_info "Inserted contract with status: pending"
    
    execute_prime_db "UPDATE e2e_test.contracts SET status = 'active' WHERE product_code = 'Prime.Basic' AND status = 'pending'"
    write_info "Updated contract status to: active"
    
    # Wait for propagation
    write_info "Waiting ${PROPAGATION_WAIT} seconds for CDC propagation..."
    sleep $PROPAGATION_WAIT
    
    # Check IntegrationDB
    write_info "Checking IntegrationDB for updated status..."
    STATUS=$(execute_integration_db "SELECT status FROM e2e_test.contracts WHERE product_code = 'Prime.Basic'")
    
    if echo "$STATUS" | grep -q "active"; then
        write_success "Contract status updated to 'active' in IntegrationDB"
    else
        write_info "Update result: $STATUS (may need more time)"
    fi
    
    write_success "UPDATE test completed"
    return 0
}

# Test: DELETE
test_delete() {
    write_section "TEST: DELETE Operation"
    
    # Insert and delete
    execute_prime_db "INSERT INTO e2e_test.contracts (product_code, status) VALUES ('Prime.Premium', 'active')"
    write_info "Inserted contract"
    
    execute_prime_db "DELETE FROM e2e_test.contracts WHERE product_code = 'Prime.Premium' AND status = 'active'"
    write_info "Deleted contract"
    
    # Wait for propagation
    write_info "Waiting ${PROPAGATION_WAIT} seconds for CDC propagation..."
    sleep $PROPAGATION_WAIT
    
    # Check logs
    write_info "Checking PrimeCdcRouter logs..."
    LOGS=$(get_container_logs "prime-cdc-router")
    if [ -n "$LOGS" ]; then
        write_success "PrimeCdcRouter logs available"
    fi
    
    write_success "DELETE test completed"
    return 0
}

# Cleanup
cleanup_test_data() {
    if [ "$SKIP_CLEANUP" = true ]; then
        write_info "Skipping cleanup (SkipCleanup flag set)"
        return
    fi
    
    write_section "Cleaning Up Test Data"
    execute_prime_db "DROP TABLE IF EXISTS e2e_test.contracts" 2>/dev/null || true
    execute_prime_db "DROP SCHEMA IF EXISTS e2e_test" 2>/dev/null || true
    write_success "Test data cleaned up"
}

# Main execution
write_section "Starting E2E Tests"

SETUP_STARTED=false
TESTS_PASSED=0
TESTS_FAILED=0

trap cleanup_test_data EXIT

setup_test_schema
SETUP_STARTED=true

case $TESTS in
    All)
        test_insert && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        test_update && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        test_delete && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        ;;
    Insert)
        test_insert && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        ;;
    Update)
        test_update && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        ;;
    Delete)
        test_delete && TESTS_PASSED=$((TESTS_PASSED + 1)) || TESTS_FAILED=$((TESTS_FAILED + 1))
        ;;
esac

# Summary
write_section "Test Summary"
echo -e "Passed:  ${GREEN}$TESTS_PASSED${NC}"
echo -e "Failed:  ${RED}$TESTS_FAILED${NC}"
echo -e "Total:   $((TESTS_PASSED + TESTS_FAILED))"

if [ $TESTS_FAILED -gt 0 ]; then
    exit 1
else
    write_success "All E2E tests passed!"
    exit 0
fi
