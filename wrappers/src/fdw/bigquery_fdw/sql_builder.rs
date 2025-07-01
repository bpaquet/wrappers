//! SQL Builder for BigQuery FDW
//! 
//! This module provides a clean builder pattern for constructing BigQuery SQL queries,
//! eliminating complex string manipulation and improving maintainability.


/// Builder for constructing BigQuery SQL queries
/// 
/// Provides a fluent interface for building SELECT, WHERE, GROUP BY, ORDER BY, and LIMIT clauses
/// with proper validation and error handling.
#[derive(Debug, Clone)]
pub struct BigQuerySqlBuilder {
    select_expressions: Vec<String>,
    from_table: Option<String>,
    where_conditions: Vec<String>,
    group_by_columns: Vec<String>,
    order_by_clauses: Vec<String>,
    limit_clause: Option<String>,
    is_distinct: bool,
}

impl BigQuerySqlBuilder {
    /// Create a new SQL builder
    pub fn new() -> Self {
        Self {
            select_expressions: Vec::new(),
            from_table: None,
            where_conditions: Vec::new(),
            group_by_columns: Vec::new(),
            order_by_clauses: Vec::new(),
            limit_clause: None,
            is_distinct: false,
        }
    }
    
    /// Add a SELECT expression
    pub fn select(mut self, expression: impl Into<String>) -> Self {
        self.select_expressions.push(expression.into());
        self
    }
    
    /// Add multiple SELECT expressions
    pub fn select_many<I, S>(mut self, expressions: I) -> Self 
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.select_expressions.extend(expressions.into_iter().map(|s| s.into()));
        self
    }
    
    
    /// Set the FROM table
    pub fn from(mut self, table: impl Into<String>) -> Self {
        self.from_table = Some(table.into());
        self
    }
    
    /// Add a WHERE condition
    pub fn where_condition(mut self, condition: impl Into<String>) -> Self {
        self.where_conditions.push(condition.into());
        self
    }
    
    /// Add multiple WHERE conditions (will be AND-ed together)
    pub fn where_conditions<I, S>(mut self, conditions: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.where_conditions.extend(conditions.into_iter().map(|s| s.into()));
        self
    }
    
    /// Add multiple GROUP BY columns
    pub fn group_by_many<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.group_by_columns.extend(columns.into_iter().map(|s| s.into()));
        self
    }
    
    /// Add multiple ORDER BY clauses
    pub fn order_by_many<I, S>(mut self, clauses: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.order_by_clauses.extend(clauses.into_iter().map(|s| s.into()));
        self
    }
    
    /// Set LIMIT clause
    pub fn limit(mut self, count: u64) -> Self {
        self.limit_clause = Some(count.to_string());
        self
    }
    
    
    /// Build the final SQL query
    pub fn build(self) -> Result<String, super::BigQueryFdwError> {
        // Validate required components
        if self.select_expressions.is_empty() {
            return Err(super::BigQueryFdwError::SqlBuilderError {
                message: "No SELECT expressions provided".to_string(),
            });
        }
        
        if self.from_table.is_none() {
            return Err(super::BigQueryFdwError::SqlBuilderError {
                message: "No FROM table provided".to_string(),
            });
        }
        
        let mut sql = String::new();
        
        // SELECT clause
        sql.push_str("SELECT ");
        if self.is_distinct {
            sql.push_str("DISTINCT ");
        }
        sql.push_str(&self.select_expressions.join(", "));
        
        // FROM clause
        sql.push_str(" FROM ");
        sql.push_str(self.from_table.as_ref().unwrap());
        
        // WHERE clause
        if !self.where_conditions.is_empty() {
            sql.push_str(" WHERE ");
            sql.push_str(&self.where_conditions.join(" AND "));
        }
        
        // GROUP BY clause
        if !self.group_by_columns.is_empty() {
            sql.push_str(" GROUP BY ");
            sql.push_str(&self.group_by_columns.join(", "));
        }
        
        // ORDER BY clause
        if !self.order_by_clauses.is_empty() {
            sql.push_str(" ORDER BY ");
            sql.push_str(&self.order_by_clauses.join(", "));
        }
        
        // LIMIT clause
        if let Some(limit) = &self.limit_clause {
            sql.push_str(" LIMIT ");
            sql.push_str(limit);
        }
        
        Ok(sql)
    }
}

/// Helper to parse column specifications from PostgreSQL planner
/// 
/// Handles the complex parsing logic for AGG:function:column, COL:column, and EXPR:expression formats
pub struct ColumnSpecParser;

impl ColumnSpecParser {
    const AGGREGATE_PREFIX: &'static str = "AGG:";
    const COLUMN_PREFIX: &'static str = "COL:";
    const EXPRESSION_PREFIX: &'static str = "EXPR:";
    
    /// Parse a column specification string into SQL expressions
    pub fn parse_column_specs(
        column_specs: &str,
        column_mapper: impl Fn(&str) -> String,
    ) -> Result<Vec<String>, super::BigQueryFdwError> {
        let mut expressions = Vec::new();
        let specs: Vec<&str> = column_specs.split(',').collect();
        
        for spec in specs {
            let spec = spec.trim();
            if spec.is_empty() {
                continue;
            }
            
            if let Some(expr) = Self::parse_single_spec(spec, &column_mapper)? {
                expressions.push(expr);
            }
        }
        
        if expressions.is_empty() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: column_specs.to_string(),
                message: "No valid column specifications found".to_string(),
            });
        }
        
        Ok(expressions)
    }
    
    /// Parse a single column specification
    fn parse_single_spec(
        spec: &str,
        column_mapper: &impl Fn(&str) -> String,
    ) -> Result<Option<String>, super::BigQueryFdwError> {
        if spec.starts_with(Self::AGGREGATE_PREFIX) {
            Self::parse_aggregate_spec(spec, column_mapper)
        } else if spec.starts_with(Self::COLUMN_PREFIX) {
            Self::parse_column_spec(spec, column_mapper)
        } else if spec.starts_with(Self::EXPRESSION_PREFIX) {
            Self::parse_expression_spec(spec)
        } else {
            Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Unknown column specification format".to_string(),
            })
        }
    }
    
    /// Parse aggregate specification: AGG:function:column
    fn parse_aggregate_spec(
        spec: &str,
        column_mapper: &impl Fn(&str) -> String,
    ) -> Result<Option<String>, super::BigQueryFdwError> {
        let parts: Vec<&str> = spec.split(':').collect();
        if parts.len() != 3 {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Invalid aggregate specification format, expected AGG:function:column".to_string(),
            });
        }
        
        let function_name = parts[1];
        let column_name = parts[2];
        
        if function_name.is_empty() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Empty function name in aggregate specification".to_string(),
            });
        }
        
        let mapped_column = if column_name == "*" {
            "*".to_string()
        } else {
            column_mapper(column_name)
        };
        
        Ok(Some(format!("{}({})", function_name, mapped_column)))
    }
    
    /// Parse column specification: COL:column_name
    fn parse_column_spec(
        spec: &str,
        column_mapper: &impl Fn(&str) -> String,
    ) -> Result<Option<String>, super::BigQueryFdwError> {
        if spec.len() <= Self::COLUMN_PREFIX.len() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Empty column name in column specification".to_string(),
            });
        }
        
        let column_name = &spec[Self::COLUMN_PREFIX.len()..];
        if column_name.is_empty() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Empty column name in column specification".to_string(),
            });
        }
        
        Ok(Some(column_mapper(column_name)))
    }
    
    /// Parse expression specification: EXPR:expression
    fn parse_expression_spec(spec: &str) -> Result<Option<String>, super::BigQueryFdwError> {
        if spec.len() <= Self::EXPRESSION_PREFIX.len() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Empty expression in expression specification".to_string(),
            });
        }
        
        let expression = &spec[Self::EXPRESSION_PREFIX.len()..];
        if expression.is_empty() {
            return Err(super::BigQueryFdwError::ColumnSpecificationError {
                spec: spec.to_string(),
                message: "Empty expression in expression specification".to_string(),
            });
        }
        
        Ok(Some(expression.to_string()))
    }
}

impl Default for BigQuerySqlBuilder {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    
    #[test]
    fn test_basic_select() {
        let sql = BigQuerySqlBuilder::new()
            .select("id")
            .select("name")
            .from("users")
            .build()
            .expect("Should build successfully");
        
        assert_eq!(sql, "SELECT id, name FROM users");
    }
    
    #[test]
    fn test_complex_query() {
        let sql = BigQuerySqlBuilder::new()
            .select_aggregate("COUNT", "*")
            .select("department")
            .from("`project.dataset.employees`")
            .where_condition("active = true")
            .where_condition("salary > 50000")
            .group_by("department")
            .order_by("department", true)
            .limit(100)
            .build()
            .expect("Should build successfully");
        
        assert_eq!(
            sql,
            "SELECT COUNT(*), department FROM `project.dataset.employees` WHERE active = true AND salary > 50000 GROUP BY department ORDER BY department LIMIT 100"
        );
    }
    
    #[test]
    fn test_column_spec_parsing() {
        let column_mapper = |col: &str| format!("`{}`", col);
        
        let specs = "AGG:COUNT:*,COL:department,EXPR:MAX(salary) - MIN(salary)";
        let expressions = ColumnSpecParser::parse_column_specs(specs, column_mapper)
            .expect("Should parse successfully");
        
        assert_eq!(expressions, vec![
            "COUNT(*)",
            "`department`",
            "MAX(salary) - MIN(salary)"
        ]);
    }
}