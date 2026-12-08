Flink compares numbers with numbers and character strings with character strings: it does not
convert one into the other. A comparison of a number with a string fails when Flink runs it, and
in the database when the server binds a parameter of one type for a column of the other.

Cast one side to the type of the other, for example:

```sql
Orders := SELECT * FROM RawOrders WHERE CAST(external_id AS BIGINT) = id;
```

A query function parameter that is compared with a column has the type of the column. Declare the
parameter with that type:

```sql
OrdersByCustomer(customerid BIGINT NOT NULL) := SELECT * FROM Orders WHERE customerid = :customerid;
```
