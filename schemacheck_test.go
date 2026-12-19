package korm

import "testing"

func TestGenerateMultiAndUniqueIndexSQL(t *testing.T) {
	if got := generateMultiIndexSQL("doctors", "city", "speciality,is_blocked,is_pharma"); got != "CREATE INDEX idx_doctors_city ON doctors (city, speciality, is_blocked, is_pharma);" {
		t.Fatalf("unexpected mindex SQL: %s", got)
	}
	// Deduplicates when tagValue already repeats the field's own column
	if got := generateMultiIndexSQL("week_exceptions", "week_start_date", "doctor_id,week_start_date"); got != "CREATE INDEX idx_week_exceptions_week_start_date ON week_exceptions (week_start_date, doctor_id);" {
		t.Fatalf("unexpected deduplicated mindex SQL: %s", got)
	}
	if got := generateUniqueMultiIndexSQL("reservations", "timeslot", "doctor_id,date,timeslot", SQLITE); got != "CREATE UNIQUE INDEX idx_reservations_timeslot ON reservations (doctor_id, date, timeslot);" {
		t.Fatalf("unexpected uindex SQL: %s", got)
	}
	if got := generateUniqueMultiIndexSQL("users", "email", "Iemail,tenant_id", POSTGRES); got != "CREATE UNIQUE INDEX idx_users_email ON users (LOWER(email), tenant_id);" {
		t.Fatalf("unexpected case-insensitive uindex SQL for postgres: %s", got)
	}
	if got := generateUniqueMultiIndexSQL("users", "email", "Iemail,tenant_id", MYSQL); got != "CREATE UNIQUE INDEX idx_users_email ON users (Iemail, tenant_id);" {
		t.Fatalf("unexpected uindex SQL for mysql: %s", got)
	}
}

func TestExtractModelSchemaMIndexAndUIndex(t *testing.T) {
	type Booking struct {
		Id       uint   `korm:"pk"`
		DoctorId uint   `korm:"mindex:date"`
		Date     string `korm:"index"`
		Timeslot string `korm:"uindex:doctor_id,date,timeslot"`
	}

	schema, err := ExtractModelSchema(Booking{}, SQLITE, "bookings")
	if err != nil {
		t.Fatalf("ExtractModelSchema: %v", err)
	}
	if schema.MIndexes["doctor_id"] != "date" {
		t.Fatalf("expected MIndexes[doctor_id]=date, got %q", schema.MIndexes["doctor_id"])
	}
	if schema.UIndexes["timeslot"] != "doctor_id,date,timeslot" {
		t.Fatalf("expected UIndexes[timeslot]=doctor_id,date,timeslot, got %q", schema.UIndexes["timeslot"])
	}
	if schema.Columns["date"].Index != "normal" {
		t.Fatalf("expected date index=normal, got %q", schema.Columns["date"].Index)
	}
}
