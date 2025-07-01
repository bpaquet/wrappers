#!/usr/bin/env ruby
# Test script for BigQuery FDW aggregate queries.

require 'pg'
require 'csv'

def run_query(conn, query)
  conn.exec("SET client_min_messages TO DEBUG1")
  result = conn.exec(query)
  conn.exec("SET client_min_messages TO ERROR")
  
  # Extract data immediately and return simple array structure
  data = result.map { |row| row.dup }
  ntuples = result.ntuples
  
  # Clear the result to free resources
  result.clear if result.respond_to?(:clear)
  
  # Return a simple hash with the data and methods we need
  {
    data: data,
    ntuples: ntuples,
    map: ->(block = nil) { block ? data.map(&block) : data },
    each: ->(block = nil) { block ? data.each(&block) : data }
  }
end

def get_bigquery_query
  log_file = "/Users/bpa/me/workspace/doctolib/foo/supabq/pg_log"
  return nil unless File.exist?(log_file)
  
  # Get all BigQuery executions since log clear
  lines = File.readlines(log_file)
  bigquery_queries = []
  
  lines.each do |line|
    if line.include?("BigQuery FDW - Executing") && line.include?("SQL:")
      match = line.match(/BigQuery FDW - Executing.*?SQL: (.+)/)
      bigquery_queries << match[1].strip if match
    end
  end
  
  # Return the last (most recent) BigQuery query
  bigquery_queries.last
end

def values_match_with_tolerance(bq_values, local_values)
  return false if bq_values.length != local_values.length
  
  bq_values.zip(local_values).all? do |bq_row, local_row|
    return false if bq_row.length != local_row.length
    
    bq_row.zip(local_row).all? do |bq_val, local_val|
      if bq_val.to_s.match?(/^-?\d*\.?\d+$/) && local_val.to_s.match?(/^-?\d*\.?\d+$/)
        (bq_val.to_f - local_val.to_f).abs <= 0.001
      else
        bq_val == local_val
      end
    end
  end
end

def clear_logs
  log_file = "/Users/bpa/me/workspace/doctolib/foo/supabq/pg_log"
  File.write(log_file, "") if File.exist?(log_file)
  sleep(0.1) # Give filesystem time to clear
end

def main
  # Load test queries from CSV
  csv_file = File.join(File.dirname(__FILE__), 'test_queries.csv')
  raise "CSV file not found: #{csv_file}" unless File.exist?(csv_file)
  
  queries = []
  CSV.foreach(csv_file, headers: true) do |row|
    queries << [row['pg_query'], row['expected_bq_query'], row['compare_only_lines']]
  end
  
  puts "BigQuery FDW Query Test"
  puts "=" * 50
  
  # Connect to PostgreSQL
  conn = PG.connect(host: "localhost", port: 5432, dbname: "bpa", user: ENV['USER'] || "bpa")
  conn.exec("SET client_min_messages TO ERROR")
  
  # Ensure connection is closed even if an exception occurs
  begin
  
  # Check tables exist
  ft_check = conn.exec("SELECT * FROM information_schema.foreign_tables WHERE foreign_table_name = 'my_test'")
  raise "Foreign table 'my_test' not found" if ft_check.ntuples == 0
  ft_check.clear if ft_check.respond_to?(:clear)
  
  table_check = conn.exec("SELECT * FROM information_schema.tables WHERE table_name = 'my_test2' AND table_type = 'BASE TABLE'")
  raise "Local table 'my_test2' not found" if table_check.ntuples == 0
  table_check.clear if table_check.respond_to?(:clear)
  
  puts "Connected to PostgreSQL - tables verified"
  
  # Test all queries
  total_tests = 0
  passed_tests = 0
  errors = []

  queries.each_with_index do |(pg_query, expected_bq_query, compare_only_lines), index|
    total_tests += 1
    
    begin
      # Clear logs and run BigQuery query
      clear_logs
      bq_result = run_query(conn, pg_query)
      actual_bq_query = get_bigquery_query
      
      # Run local query
      local_query = pg_query.gsub('my_test', 'my_test2')
      local_result = run_query(conn, local_query)
      
      # Check results match - either full comparison or just row count
      if compare_only_lines && !compare_only_lines.empty?
        # Only compare number of rows
        bq_row_count = bq_result[:ntuples]
        local_row_count = local_result[:ntuples]
        
        unless bq_row_count == local_row_count
          puts "#{index} ❌ #{pg_query} → #{actual_bq_query || 'NO BQ QUERY'}: Row count differs (BQ: #{bq_row_count}, Local: #{local_row_count})"
          errors << "Row count mismatch for query: #{pg_query} (BQ: #{bq_row_count}, Local: #{local_row_count})"
          next
        end
      else
        # Full result comparison
        bq_values = bq_result[:data].map { |row| row.values }.sort
        local_values = local_result[:data].map { |row| row.values }.sort
        
        unless values_match_with_tolerance(bq_values, local_values)
          puts "#{index} ❌ #{pg_query} → #{actual_bq_query || 'NO BQ QUERY'}: Results differ"
          errors << "Result mismatch for query: #{pg_query}"
          next
        end
      end
      
      # Check BigQuery query matches expected
      unless actual_bq_query
        puts "#{index} ❌ #{pg_query} → NO BQ QUERY: Missing BigQuery execution"
        errors << "No BigQuery query captured for: #{pg_query}"
        next
      end
      
      if actual_bq_query.strip.downcase == expected_bq_query.strip.downcase
        comparison_mode = compare_only_lines && !compare_only_lines.empty? ? " [row count only]" : ""
        puts "#{index} ✅ #{pg_query} → #{actual_bq_query}#{comparison_mode}"
        passed_tests += 1
      else
        puts "#{index} ❌ #{pg_query}"
        puts "   Actual:   #{actual_bq_query}"
        puts "   Expected: #{expected_bq_query}"
        errors << "BigQuery query mismatch for: #{pg_query}"
      end
    rescue => e
      puts "#{index} ❌ #{pg_query} → ERROR: #{e.message}"
      errors << "Error executing query '#{pg_query}': #{e.message}"
    ensure
      # Force garbage collection periodically to help with memory management
      GC.start if (index % 10) == 0
    end
  end
  
  ensure
    conn.close if conn && !conn.finished?
  end
  
  puts "=" * 50
  puts "SUMMARY: #{passed_tests}/#{total_tests} tests passed"
  
  if errors.empty?
    puts "✅ All tests passed - BigQuery FDW working correctly"
  else
    puts "❌ #{errors.length} test(s) failed:"
    errors.each_with_index do |error, i|
      puts "  #{i + 1}. #{error}"
    end
    raise "Some tests failed"
  end
end

if __FILE__ == $0
  # Suppress PostgreSQL debug logs
  $stderr.reopen('/dev/null', 'w')
  
  begin
    main
  rescue => e
    puts "❌ Test failed: #{e.message}"
    exit 1
  end
end