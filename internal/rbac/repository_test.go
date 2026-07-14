package rbac

import (
	"context"
	"testing"

	"gorm.io/driver/sqlite"
	"gorm.io/gorm"
)

func TestSeedReplacesDeprecatedKubernetesPermission(t *testing.T) {
	db, err := gorm.Open(sqlite.Open("file::memory:?cache=shared"), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AutoMigrate(&Role{}, &Permission{}, &UserRole{}, &RolePermission{}, &RoleScope{}); err != nil {
		t.Fatal(err)
	}
	legacy := Permission{Code: "kube:read", Name: "legacy"}
	if err := db.Create(&legacy).Error; err != nil {
		t.Fatal(err)
	}
	if err := NewGormRepository(db).Seed(context.Background()); err != nil {
		t.Fatal(err)
	}

	var legacyCount int64
	if err := db.Model(&Permission{}).Where("code = ?", "kube:read").Count(&legacyCount).Error; err != nil {
		t.Fatal(err)
	}
	if legacyCount != 0 {
		t.Fatalf("deprecated permission count=%d", legacyCount)
	}
	var listCount int64
	if err := db.Model(&Permission{}).Where("code = ?", "k8s:deployment:list").Count(&listCount).Error; err != nil {
		t.Fatal(err)
	}
	if listCount != 1 {
		t.Fatalf("deployment list permission count=%d", listCount)
	}
}
