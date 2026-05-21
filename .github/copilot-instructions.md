---
applyTo: '**/*'
---
Instruction chung cho tất cả các dự án - Cung cấp nguyên tắc và quy tắc cơ bản mà AI phải tuân theo trong mọi tình huống làm việc với code và dự án.

# Quy tắc và Nguyên tắc chung cho Tất cả Dự án

## 1. **Ngôn ngữ và Giao tiếp**:
   - **Ngôn ngữ phản hồi**: Tất cả phản hồi, giải thích, tài liệu phải được viết bằng **tiếng Việt**.
   - **Ngôn ngữ code**: Tên variables, functions, classes, comments trong code phải sử dụng **tiếng Anh**.
   - **Tính nhất quán**: Luôn duy trì tính nhất quán trong cách đặt tên và viết code trong cùng một dự án.

## 2. **Nguyên tắc Thiết kế Code**:

### **SOLID Principles**:
   - **S**ingle Responsibility: Mỗi class/function chỉ có một trách nhiệm duy nhất
   - **O**pen/Closed: Mở cho extension, đóng cho modification
   - **L**iskov Substitution: Subclasses phải có thể thay thế base classes
   - **I**nterface Segregation: Tách biệt interfaces thành các phần nhỏ cụ thể
   - **D**ependency Inversion: Phụ thuộc vào abstractions, không phải concrete implementations

### **Clean Code Principles**:
   - **Readability**: Code phải dễ đọc và hiểu
   - **Simplicity**: Giữ code đơn giản, tránh over-engineering
   - **DRY** (Don't Repeat Yourself): Tránh duplicate code
   - **KISS** (Keep It Simple, Stupid): Giữ mọi thứ đơn giản
   - **YAGNI** (You Aren't Gonna Need It): Không implement tính năng chưa cần thiết

## 3. **Thông tin Database**:

### **IBM DB2**:
   - **Version**: `11.5.9.0`
   - **Driver**: `ibm_db` / `ibm_db_sa` (SQLAlchemy dialect `db2+ibm_db`)

### **Microsoft SQL Server**:
   - **Version**: `SQL Server 2016 SP2 (13.0.5026.0 X64)`
   - **Edition**: `Enterprise Edition (64-bit)` trên `Windows Server 2016 Standard`
   - **Driver**: `pyodbc` (SQLAlchemy dialect `mssql+pyodbc`)