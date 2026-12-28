package integrations

import (
	"testing"

	"go.keploy.io/server/v3/pkg/agent/proxy/integrations/dynamicval"
	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
)

func TestAllowOutsideRecordingChangedValueWithKind_LockNameRefusedEvenWhenOwnOrBoot(t *testing.T) {
	lockMocks := []struct {
		name string
		mk   *models.Mock
	}{
		{
			name: "postgres_shedlock_relations",
			mk: &models.Mock{
				Name: "pg-lock-1",
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE shedlock SET lock_until = $1, locked_at = $2, locked_by = $3 WHERE name = $4",
							Relations:     []string{"public.shedlock"},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "postgres_job_locks_sql_only",
			mk: &models.Mock{
				Name: "pg-lock-2",
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: `DELETE FROM "app"."job_locks" WHERE lock_name = $1`,
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "mysql_shedlock_query",
			mk: &models.Mock{
				Name: "mysql-lock-1",
				Kind: models.MySQL,
				Spec: models.MockSpec{
					MySQLRequests: []mysql.Request{
						{
							PacketBundle: mysql.PacketBundle{
								Message: &mysql.QueryPacket{
									Query: "UPDATE `shedlock` SET lock_until = '2026-12-28 10:05:00' WHERE name = 'job1'",
								},
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "mysql_qrtz_prepare",
			mk: &models.Mock{
				Name: "mysql-lock-2",
				Kind: models.MySQL,
				Spec: models.MockSpec{
					MySQLRequests: []mysql.Request{
						{
							PacketBundle: mysql.PacketBundle{
								Message: &mysql.StmtPreparePacket{
									Query: "UPDATE qrtz_locks SET locked_by = ? WHERE lock_name = ?",
								},
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "http1_locks_path",
			mk: &models.Mock{
				Name: "http1-lock-1",
				Kind: models.HTTP,
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: models.Method("POST"),
						URL:    "http://locks.local/locks/job1/renew",
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "http2_locks_path",
			mk: &models.Mock{
				Name: "http2-lock-1",
				Kind: models.HTTP2,
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method: models.Method("PUT"),
						URL:    "/locks/job1",
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "grpc_lock_service",
			mk: &models.Mock{
				Name: "grpc-lock-1",
				Kind: models.GRPC_EXPORT,
				Spec: models.MockSpec{
					GRPCReq: &models.GrpcReq{
						Headers: models.GrpcHeaders{
							PseudoHeaders: map[string]string{
								":path": "/locks.LockService/RenewLock",
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "mongo_shedlock_op_msg",
			mk: &models.Mock{
				Name: "mongo-lock-1",
				Kind: models.Mongo,
				Spec: models.MockSpec{
					MongoRequests: []models.MongoRequest{
						{
							Message: &models.MongoOpMessage{
								Sections: []string{`{ SectionSingle msg: {"update":"shedlock","updates":[{"q":{"_id":"job1"},"u":{"$set":{"lockedBy":"pod-1"}}}]}}`},
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "redis_lock_key_prefix",
			mk: &models.Mock{
				Name: "redis-lock-1",
				Kind: models.REDIS,
				Spec: models.MockSpec{
					GenericRequests: []models.Payload{
						{
							Origin: models.FromClient,
							Message: []models.OutputBinary{
								{Type: models.String, Data: "*5\r\n$3\r\nSET\r\n$9\r\nlock:job1\r\n$5\r\npod-1\r\n$2\r\nPX\r\n$5\r\n30000\r\n"},
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "metadata_lock_table",
			mk: &models.Mock{
				Name: "aero-lock-1",
				Kind: models.Aerospike,
				Spec: models.MockSpec{
					Metadata: map[string]string{"set": "distributed_locks"},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
	}

	for _, tc := range lockMocks {
		t.Run(tc.name, func(t *testing.T) {
			ownDB := stubOutsideGuardDB{
				outsideView: false,
				inTest:      true,
				ownMock:     map[string]bool{tc.mk.Name: true},
			}
			gapDB := stubOutsideGuardDB{
				outsideView: true,
				inTest:      false,
				beforeFirst: false,
				outsideMock: map[string]bool{tc.mk.Name: true},
			}
			bootDB := stubOutsideGuardDB{
				outsideView: true,
				inTest:      false,
				beforeFirst: true,
				outsideMock: map[string]bool{tc.mk.Name: true},
			}

			// Never-recorded lock name (VerdictUnclear or VerdictDifferent) on
			// lock-name predicate (isWrite=false) MUST be refused in EVERY state:
			// open test own==true, gap outside==true, and app start beforeFirst==true.
			for _, verdict := range []dynamicval.Verdict{dynamicval.VerdictUnclear, dynamicval.VerdictDifferent} {
				if AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, verdict, dynamicval.KindNone, false, false) {
					t.Errorf("own==true lock predicate with %v must be refused", verdict)
				}
				if AllowOutsideRecordingChangedValueWithKind(gapDB, tc.mk, verdict, dynamicval.KindNone, false, false) {
					t.Errorf("gap lock predicate with %v must be refused", verdict)
				}
				if AllowOutsideRecordingChangedValueWithKind(bootDB, tc.mk, verdict, dynamicval.KindNone, false, false) {
					t.Errorf("app-start lock predicate with %v must be refused", verdict)
				}
			}

			// Moved clock (VerdictAppMinted + KindTimestamp) stays allowed everywhere.
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictAppMinted, dynamicval.KindTimestamp, false, false) {
				t.Errorf("own==true moved clock must stay allowed")
			}
			if !AllowOutsideRecordingChangedValueWithKind(bootDB, tc.mk, dynamicval.VerdictAppMinted, dynamicval.KindTimestamp, false, false) {
				t.Errorf("app-start moved clock must stay allowed")
			}

			// App-minted UUID lock key (VerdictAppMinted + KindUUID) stays allowed on own & app-start.
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictAppMinted, dynamicval.KindUUID, false, false) {
				t.Errorf("own==true app-minted UUID lock key must stay allowed")
			}
			if !AllowOutsideRecordingChangedValueWithKind(bootDB, tc.mk, dynamicval.VerdictAppMinted, dynamicval.KindUUID, false, false) {
				t.Errorf("app-start app-minted UUID lock key must stay allowed")
			}

			// Write-payload pod owner (isWrite=true, VerdictUnclear/VerdictAppMinted)
			// stays allowed on own & app-start so pod-new renewals are never broken.
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, false, true) {
				t.Errorf("own==true write-payload pod owner must stay allowed")
			}
			if !AllowOutsideRecordingChangedValueWithKind(bootDB, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, false, true) {
				t.Errorf("app-start write-payload pod owner must stay allowed")
			}

			// Explicit OutsideRecordingWriteRefuseLockName policy on isWrite=true
			// MUST refuse VerdictUnclear/VerdictDifferent in EVERY state (own==true,
			// gap, app-start) while allowing VerdictAppMinted and markedNoise.
			for _, verdict := range []dynamicval.Verdict{dynamicval.VerdictUnclear, dynamicval.VerdictDifferent} {
				if AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, verdict, dynamicval.KindNone, false, true, OutsideRecordingWriteRefuseLockName) {
					t.Errorf("own==true explicit lock-name policy with %v must be refused", verdict)
				}
				if AllowOutsideRecordingChangedValueWithKind(gapDB, tc.mk, verdict, dynamicval.KindNone, false, true, OutsideRecordingWriteRefuseLockName) {
					t.Errorf("gap explicit lock-name policy with %v must be refused", verdict)
				}
				if AllowOutsideRecordingChangedValueWithKind(bootDB, tc.mk, verdict, dynamicval.KindNone, false, true, OutsideRecordingWriteRefuseLockName) {
					t.Errorf("app-start explicit lock-name policy with %v must be refused", verdict)
				}
			}
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictAppMinted, dynamicval.KindUUID, false, true, OutsideRecordingWriteRefuseLockName) {
				t.Errorf("own==true explicit lock-name policy with VerdictAppMinted must stay allowed")
			}
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, true, true, OutsideRecordingWriteRefuseLockName) {
				t.Errorf("own==true explicit lock-name policy with markedNoise must stay allowed")
			}

			// User-marked noise stays allowed.
			if !AllowOutsideRecordingChangedValueWithKind(ownDB, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, true, false) {
				t.Errorf("markedNoise must stay allowed")
			}
		})
	}

	// Verify lock-table and lock-owner helper classification boundaries.
	t.Run("helper_boundaries", func(t *testing.T) {
		for _, wantTrue := range []string{"shedlock", `"public"."shedlock"`, "qrtz_locks", "job_locks", "distributed_lock", "task_leases", "locks", "leases"} {
			if !IsKnownLockTableName(wantTrue) {
				t.Errorf("IsKnownLockTableName(%q) = false, want true", wantTrue)
			}
		}
		for _, wantFalse := range []string{"", "stock", "orders", "blocks", "clocks", "stocks", "unlock", "price"} {
			if IsKnownLockTableName(wantFalse) {
				t.Errorf("IsKnownLockTableName(%q) = true, want false", wantFalse)
			}
		}
		for _, wantOwner := range []string{"locked_by", "query.locked_by", "shedlock.locked_by", "holder_identity", "instance_name", "pod_name", "worker_id"} {
			if !IsKnownLockOwnerFieldName(wantOwner) {
				t.Errorf("IsKnownLockOwnerFieldName(%q) = false, want true", wantOwner)
			}
		}
		for _, wantNotOwner := range []string{"", "name", "lock_name", "path.locks", "key", "job_name", "_id"} {
			if IsKnownLockOwnerFieldName(wantNotOwner) {
				t.Errorf("IsKnownLockOwnerFieldName(%q) = true, want false", wantNotOwner)
			}
		}
	})

	// Ordinary tables (including words containing "lock" as a substring like
	// "blocks" / "clocks" / "unlock") MUST stay answered on unused own==true
	// and app-start (preserving v3.13.23 behavior).
	ordinaryMocks := []struct {
		name string
		mk   *models.Mock
	}{
		{
			name: "postgres_stock",
			mk: &models.Mock{
				Name: "pg-ord-stock",
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE stock SET seen_at = $1 WHERE sku = $2",
							Relations:     []string{"public.stock"},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "postgres_blocks_substring",
			mk: &models.Mock{
				Name: "pg-ord-blocks",
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "UPDATE blocks SET height = $1 WHERE id = $2",
							Relations:     []string{"blocks"},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "mysql_clocks_substring",
			mk: &models.Mock{
				Name: "mysql-ord-clocks",
				Kind: models.MySQL,
				Spec: models.MockSpec{
					MySQLRequests: []mysql.Request{
						{
							PacketBundle: mysql.PacketBundle{
								Message: &mysql.QueryPacket{
									Query: "UPDATE clocks SET tz = 'UTC' WHERE name = 'c1'",
								},
							},
						},
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
		{
			name: "http2_orders_path",
			mk: &models.Mock{
				Name: "http2-ord-orders",
				Kind: models.HTTP2,
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method: models.Method("POST"),
						URL:    "/orders/order-1001",
					},
				},
				TestModeInfo: models.TestModeInfo{Lifetime: models.LifetimePerTest},
			},
		},
	}

	for _, tc := range ordinaryMocks {
		t.Run("ordinary_"+tc.name, func(t *testing.T) {
			ownUnused := stubOutsideGuardDB{
				outsideView: false,
				inTest:      true,
				ownMock:     map[string]bool{tc.mk.Name: true},
			}
			ownUsed := stubOutsideGuardDB{
				outsideView: false,
				inTest:      true,
				ownMock:     map[string]bool{tc.mk.Name: true},
				usedMock:    map[string]bool{tc.mk.Name: true},
			}
			if !AllowOutsideRecordingChangedValueWithKind(ownUnused, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Errorf("ordinary table unused own==true VerdictUnclear must stay allowed (v3.13.23)")
			}
			if AllowOutsideRecordingChangedValueWithKind(ownUsed, tc.mk, dynamicval.VerdictUnclear, dynamicval.KindNone, false, false) {
				t.Errorf("ordinary table used own==true VerdictUnclear (isWrite=false) must stay refused")
			}
		})
	}
}
