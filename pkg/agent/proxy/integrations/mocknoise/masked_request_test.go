package mocknoise

import (
	"encoding/base64"
	"fmt"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.keploy.io/server/v3/pkg/models"
	"go.keploy.io/server/v3/pkg/models/mysql"
	"go.keploy.io/server/v3/pkg/models/postgres"
)

func TestHasMaskedRequestValues_AllProtocolKinds(t *testing.T) {
	const fakeEmail = "zqxk@wmbp.com"
	noisePat := "^" + regexp.QuoteMeta(fakeEmail) + "$"
	bareMeta := func() map[string]string {
		return map[string]string{PIIMetadataKey: "v1:9f86d081884c7d65"}
	}
	maskedMeta := func(fields string) map[string]string {
		return map[string]string{
			PIIMetadataKey:       "v1:9f86d081884c7d65",
			PIIFieldsMetadataKey: fields,
			PIINoiseMetadataKey:  "1",
		}
	}
	b64 := func(s string) string {
		return base64.StdEncoding.EncodeToString([]byte(s))
	}

	type pgV2Query struct {
		String string
	}

	cases := []struct {
		name      string
		bare      *models.Mock
		respOnly  *models.Mock
		reqMasked *models.Mock
	}{
		{
			name: "http",
			bare: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1500001"},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"id":1500001}`},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: response.body.email"),
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1500001"},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: fmt.Sprintf(`{"id":1500001,"email":%q}`, fakeEmail)},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: request.body.email"),
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/users", Body: fmt.Sprintf(`{"email":%q}`, fakeEmail)},
					HTTPResp: &models.HTTPResp{StatusCode: 201, Body: `{"ok":true}`},
				},
			},
		},
		{
			name: "http2",
			bare: &models.Mock{
				Kind: models.HTTP2,
				Spec: models.MockSpec{
					Metadata:  bareMeta(),
					HTTP2Req:  &models.HTTP2Req{Method: "GET", URL: "/v2/users/1500001", Authority: "api.example"},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"id":1500001}`},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata:  maskedMeta("email: http2.email"),
					HTTP2Req:  &models.HTTP2Req{Method: "GET", URL: "/v2/users/1500001", Authority: "api.example"},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: fmt.Sprintf(`{"email":%q}`, fakeEmail)},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata:  maskedMeta("email: http2.email"),
					HTTP2Req:  &models.HTTP2Req{Method: "POST", URL: "/v2/users?email=zqxk%40wmbp.com", Authority: "api.example"},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
		},
		{
			name: "grpc",
			bare: &models.Mock{
				Kind: models.GRPC_EXPORT,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GRPCReq:  &models.GrpcReq{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"customer_id":"1500001"}`}},
					GRPCResp: &models.GrpcResp{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"ok":true}`}},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GRPC_EXPORT,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: grpc.email"),
					GRPCReq:  &models.GrpcReq{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"customer_id":"1500001"}`}},
					GRPCResp: &models.GrpcResp{Body: models.GrpcLengthPrefixedMessage{DecodedData: fmt.Sprintf(`{"email":%q}`, fakeEmail)}},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GRPC_EXPORT,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: grpc.email"),
					GRPCReq:  &models.GrpcReq{Body: models.GrpcLengthPrefixedMessage{DecodedData: fmt.Sprintf(`{"email":%q}`, fakeEmail)}},
					GRPCResp: &models.GrpcResp{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"ok":true}`}},
				},
			},
		},
		{
			name: "mysql_query_and_bind",
			bare: &models.Mock{
				Kind: models.MySQL,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.QueryPacket{Query: "SELECT id, email FROM users WHERE id = 1500001"}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.MySQL,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: mysql.email"),
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.StmtExecutePacket{Parameters: []mysql.Parameter{{Value: int64(1500001)}}}}},
					},
					MySQLResponses: []mysql.Response{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.TextResultSet{Rows: []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "email", Value: fakeEmail}}}}}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.MySQL,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: mysql.email"),
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.StmtExecutePacket{Parameters: []mysql.Parameter{{Value: fakeEmail}}}}},
					},
				},
			},
		},
		{
			name: "postgres_v3",
			bare: &models.Mock{
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id, email FROM users WHERE id = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell(int64(1500001))},
						},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.PostgresV3,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: postgresv3.email"),
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id, email FROM users WHERE id = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell(int64(1500001))},
							Response: &models.PostgresV3Response{
								Rows: []models.PostgresV3Cells{{models.NewValueCell(int64(1500001)), models.NewValueCell(fakeEmail)}},
							},
						},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.PostgresV3,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: postgresv3.email"),
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id FROM users WHERE email = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell(fakeEmail)},
						},
					},
				},
			},
		},
		{
			name: "postgres_v2",
			bare: &models.Mock{
				Kind: models.PostgresV2,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					PostgresRequestsV2: []postgres.Request{
						{PacketBundle: postgres.PacketBundle{Packets: []postgres.Packet{{Message: pgV2Query{String: "SELECT email FROM users WHERE id = 1500001"}}}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.PostgresV2,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: postgresv2.email"),
					PostgresRequestsV2: []postgres.Request{
						{PacketBundle: postgres.PacketBundle{Packets: []postgres.Packet{{Message: pgV2Query{String: "SELECT email FROM users WHERE id = 1500001"}}}}},
					},
					PostgresResponsesV2: []postgres.Response{
						{Payload: fakeEmail},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.PostgresV2,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: postgresv2.email"),
					PostgresRequestsV2: []postgres.Request{
						{PacketBundle: postgres.PacketBundle{Packets: []postgres.Packet{{Message: pgV2Query{String: "INSERT INTO users(email) VALUES ('" + fakeEmail + "')"}}}}},
					},
				},
			},
		},
		{
			name: "mongo",
			bare: &models.Mock{
				Kind: models.Mongo,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					MongoRequests: []models.MongoRequest{
						{Message: &models.MongoOpMessage{Sections: []string{`{"find":"users","filter":{"customer_id":"1500001"}}`}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.Mongo,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: mongo.email"),
					MongoRequests: []models.MongoRequest{
						{Message: &models.MongoOpMessage{Sections: []string{`{"find":"users","filter":{"customer_id":"1500001"}}`}}},
					},
					MongoResponses: []models.MongoResponse{
						{Message: &models.MongoOpMessage{Sections: []string{fmt.Sprintf(`{"cursor":{"firstBatch":[{"email":%q}]}}`, fakeEmail)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.Mongo,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: mongo.email"),
					MongoRequests: []models.MongoRequest{
						{Message: &models.MongoOpMessage{Sections: []string{fmt.Sprintf(`{"find":"users","filter":{"email":%q}}`, fakeEmail)}}},
					},
				},
			},
		},
		{
			name: "dns",
			bare: &models.Mock{
				Kind: models.DNS,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					DNSReq:   &models.DNSReq{Name: "users.internal."},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.DNS,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: dns.txt"),
					DNSReq:   &models.DNSReq{Name: "users.internal."},
					DNSResp:  &models.DNSResp{Answers: []string{fakeEmail}},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.DNS,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: dns.name"),
					DNSReq:   &models.DNSReq{Name: fakeEmail},
				},
			},
		},
		{
			name: "redis",
			bare: &models.Mock{
				Kind: models.REDIS,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "*2\r\n$3\r\nGET\r\n$12\r\nuser:1500001\r\n"}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.REDIS,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: redis.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "*2\r\n$3\r\nGET\r\n$12\r\nuser:1500001\r\n"}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf("$%d\r\n%s\r\n", len(fakeEmail), fakeEmail)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.REDIS,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: redis.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf("*3\r\n$3\r\nSET\r\n$12\r\nuser:1500001\r\n$%d\r\n%s\r\n", len(fakeEmail), fakeEmail)}}},
					},
				},
			},
		},
		{
			name: "kafka_with_rawBodyB64",
			bare: &models.Mock{
				Kind: models.KAFKA,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf(`{"header":{"apiKey":0},"rawBodyB64":%q}`, b64("cust=1500001"))}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.KAFKA,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: kafka.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf(`{"header":{"apiKey":1},"rawBodyB64":%q}`, b64("topic=users"))}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf(`{"header":{"apiKey":1},"rawBodyB64":%q}`, b64("email="+fakeEmail))}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.KAFKA,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: kafka.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: fmt.Sprintf(`{"header":{"apiKey":0},"rawBodyB64":%q}`, b64("email="+fakeEmail))}}},
					},
				},
			},
		},
		{
			name: "aerospike_binary",
			bare: &models.Mock{
				Kind: models.Aerospike,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("AS_GET:1500001")}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.Aerospike,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: aerospike.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("AS_GET:1500001")}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("email=" + fakeEmail)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.Aerospike,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: aerospike.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("AS_PUT:1500001:" + fakeEmail)}}},
					},
				},
			},
		},
		{
			name: "generic",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("GET cust:1500001")}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("GET cust:1500001")}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64(`{"email":"` + fakeEmail + `"}`)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64(`SET cust:1500001 {"email":"` + fakeEmail + `"}`)}}},
					},
				},
			},
		},
		{
			name: "sqlserver_tds_utf16le",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: base64.StdEncoding.EncodeToString(encodeUTF16LE("SELECT email FROM users WHERE id=1500001"))}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: base64.StdEncoding.EncodeToString(encodeUTF16LE("SELECT email FROM users WHERE id=1500001"))}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: base64.StdEncoding.EncodeToString(encodeUTF16LE(fakeEmail))}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: base64.StdEncoding.EncodeToString(encodeUTF16LE("INSERT INTO users(email) VALUES (N'" + fakeEmail + "')"))}}},
					},
				},
			},
		},
		{
			name: "couchbase",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("\x80\x00\x00\x0ccust:1500001")}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("\x80\x00\x00\x0ccust:1500001")}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64(`{"email":"` + fakeEmail + `"}`)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("\x80\x01\x00\x0ccust:1500001{\"email\":\"" + fakeEmail + "\"}")}}},
					},
				},
			},
		},
		{
			name: "memcached",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "get cust:1500001\r\n"}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "get cust:1500001\r\n"}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "VALUE cust:1500001 0 13\r\n" + fakeEmail + "\r\nEND\r\n"}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "String", Data: "set cust:1500001 0 0 13\r\n" + fakeEmail + "\r\n"}}},
					},
				},
			},
		},
		{
			name: "pulsar",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("PULSAR_SEND:cust=1500001")}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("PULSAR_FLOW:cust=1500001")}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("PULSAR_MSG:" + fakeEmail)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("PULSAR_SEND:" + fakeEmail)}}},
					},
				},
			},
		},
		{
			name: "sqs_and_zookeeper",
			bare: &models.Mock{
				Kind: models.GENERIC,
				Spec: models.MockSpec{
					Metadata: bareMeta(),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("/leases/1500001")}}},
					},
				},
			},
			respOnly: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("/leases/1500001")}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64(fakeEmail)}}},
					},
				},
			},
			reqMasked: &models.Mock{
				Kind:  models.GENERIC,
				Noise: []string{noisePat},
				Spec: models.MockSpec{
					Metadata: maskedMeta("email: generic.email"),
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{Type: "Base64", Data: b64("/leases/1500001:" + fakeEmail)}}},
					},
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if HasMaskedValues(tc.bare) {
				t.Fatalf("bare stamp: HasMaskedValues = true, want false")
			}
			if HasMaskedRequestValues(tc.bare) {
				t.Fatalf("bare stamp: HasMaskedRequestValues = true, want false")
			}
			if !HasMaskedValues(tc.respOnly) {
				t.Fatalf("response-only mask: HasMaskedValues = false, want true")
			}
			if HasMaskedRequestValues(tc.respOnly) {
				t.Fatalf("response-only mask: HasMaskedRequestValues = true, want false")
			}
			if !HasMaskedValues(tc.reqMasked) {
				t.Fatalf("request mask: HasMaskedValues = false, want true")
			}
			if !HasMaskedRequestValues(tc.reqMasked) {
				t.Fatalf("request mask: HasMaskedRequestValues = false, want true")
			}
		})
	}
}

func TestHasMaskedRequestValues_EdgeCases(t *testing.T) {
	cases := []struct {
		name string
		mock *models.Mock
		want bool
	}{
		{
			name: "nil mock",
			mock: nil,
			want: false,
		},
		{
			name: "blanked PII stamp is always treated as request masked",
			mock: &models.Mock{
				Kind: models.MySQL,
				Spec: models.MockSpec{
					Metadata: map[string]string{PIIMetadataKey: PIIBlankedStamp},
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.QueryPacket{Query: "SELECT 1"}}},
					},
				},
			},
			want: true,
		},
		{
			name: "legacy HTTP response-only keployPIIFields without Noise returns false",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: response.body.email, phone: response.header.x-phone",
					},
					HTTPReq: &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1"},
				},
			},
			want: false,
		},
		{
			name: "legacy HTTP request keployPIIFields without Noise returns true",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: request.body.email",
					},
					HTTPReq: &models.HTTPReq{Method: "POST", URL: "https://api.example/users"},
				},
			},
			want: true,
		},
		{
			name: "legacy DB keployPIIFields without Noise is ambiguous and returns true",
			mock: &models.Mock{
				Kind: models.MySQL,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: mysql.email",
					},
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.QueryPacket{Query: "SELECT id FROM users"}}},
					},
				},
			},
			want: true,
		},
		{
			name: "keployRedaction stamp without Noise is ambiguous and returns true",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{RedactionMetadataKey: "keyed-v1 kid-1"},
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1"},
				},
			},
			want: true,
		},
		{
			name: "custom non-literal regex Noise matches compared request header",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^svc\.Op-[0-9]{4}$`},
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/items", Header: map[string]string{"X-Amz-Target": "svc.Op-1234"}},
					HTTPResp: &models.HTTPResp{StatusCode: 200},
				},
			},
			want: true,
		},
		{
			name: "HTTP masked Authorization Bearer header is not compared and returns false",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^masked-bearer-tok-999$`},
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: "GET",
						URL:    "https://api.example/users/1500001",
						Header: map[string]string{
							"Authorization": "Bearer masked-bearer-tok-999",
							"X-Api-Key":     "masked-bearer-tok-999",
						},
					},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"id":1500001}`},
				},
			},
			want: false,
		},
		{
			name: "HTTP2 masked Authorization and X-Api-Key headers return false",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^masked-h2-tok-777$`},
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method:    "GET",
						URL:       "/v2/users/1500001",
						Authority: "api.example",
						Headers: map[string]string{
							"authorization": "Bearer masked-h2-tok-777",
							"x-api-key":     "masked-h2-tok-777",
						},
					},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"id":1500001}`},
				},
			},
			want: false,
		},
		{
			name: "gRPC masked authorization ordinary header returns false",
			mock: &models.Mock{
				Kind:  models.GRPC_EXPORT,
				Noise: []string{`^masked-grpc-tok-555$`},
				Spec: models.MockSpec{
					GRPCReq: &models.GrpcReq{
						Headers: models.GrpcHeaders{
							PseudoHeaders:   map[string]string{":path": "/users.Service/GetUser"},
							OrdinaryHeaders: map[string]string{"authorization": "Bearer masked-grpc-tok-555", "x-api-key": "masked-grpc-tok-555"},
						},
						Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"customer_id":"1500001"}`},
					},
					GRPCResp: &models.GrpcResp{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"ok":true}`}},
				},
			},
			want: false,
		},
		{
			name: "HTTP masked Authorization plus masked body still returns true",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^masked-bearer-tok-999$`, `^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: "POST",
						URL:    "https://api.example/users",
						Header: map[string]string{"Authorization": "Bearer masked-bearer-tok-999"},
						Body:   `{"email":"zqxk@wmbp.com"}`,
					},
					HTTPResp: &models.HTTPResp{StatusCode: 201},
				},
			},
			want: true,
		},
		{
			name: "legacy keployPIIFields uncompared request.header.authorization returns false",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "secret: request.header.authorization, email: response.body.email",
					},
					HTTPReq: &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1"},
				},
			},
			want: false,
		},
		{
			name: "legacy keployPIIFields compared request.header.x-amz-target returns true",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "custom: request.header.x-amz-target",
					},
					HTTPReq: &models.HTTPReq{Method: "POST", URL: "https://api.example/"},
				},
			},
			want: true,
		},
		{
			name: "value-form MySQL control packet with answer-only mask returns false",
			mock: &models.Mock{
				Kind:  models.MySQL,
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: mysql.PingPacket{Command: 0x0e}}},
					},
					MySQLResponses: []mysql.Response{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.TextResultSet{Rows: []*mysql.TextRow{{Values: []mysql.ColumnEntry{{Name: "email", Value: "zqxk@wmbp.com"}}}}}}},
					},
				},
			},
			want: false,
		},
		{
			name: "Kafka multiple rawBodyB64 entries matches second entry",
			mock: &models.Mock{
				Kind:  models.KAFKA,
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{
							Type: "String",
							Data: `{"parts":[{"rawBodyB64":"Y2xlYW4="},{"rawBodyB64":"` + base64.StdEncoding.EncodeToString([]byte("email=zqxk@wmbp.com")) + `"}]}`,
						}}},
					},
				},
			},
			want: true,
		},
		{
			name: "custom non-literal regex Noise in response only returns false",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^tok-[0-9]{4}$`},
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/items"},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"secret":"tok-1234"}`},
				},
			},
			want: false,
		},
		{
			name: "dropped numeric overflow fails closed",
			mock: &models.Mock{
				Kind:  models.MySQL,
				Noise: []string{"^2602970930$"},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:         "v1:abc",
						PIIFieldsMetadataKey:   "phone: mysql.phone",
						piiUnmaskedMetadataKey: "number-too-large-dropped",
					},
					MySQLRequests: []mysql.Request{
						{PacketBundle: mysql.PacketBundle{Message: &mysql.StmtExecutePacket{Parameters: []mysql.Parameter{{Value: int32(0)}}}}},
					},
				},
			},
			want: true,
		},
		{
			name: "postgres v3 numeric bind matches masked phone in Noise",
			mock: &models.Mock{
				Kind:  models.PostgresV3,
				Noise: []string{"^2602970930$"},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "phone: postgresv3.phone",
					},
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id FROM users WHERE phone = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell(int64(2602970930))},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "postgres v3 data snapshot mock is response-only",
			mock: &models.Mock{
				Kind:  models.PostgresV3,
				Noise: []string{"^zqxk@wmbp\\.com$"},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: postgresv3.email",
						PIINoiseMetadataKey:  "1",
					},
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeData,
						Data: &models.PostgresV3DataSpec{
							Table: "users",
							Rows:  []models.PostgresV3Cells{{models.NewValueCell("zqxk@wmbp.com")}},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "postgres v3 redacted bind without Noise returns false (guards consult redacted-bind callback)",
			mock: &models.Mock{
				Kind: models.PostgresV3,
				Spec: models.MockSpec{
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id FROM sessions WHERE token = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell("obfuscated-secret-bind")},
						},
					},
				},
			},
			want: false,
		},
		{
			name: "legacy PII writer without keployPIINoise marker and answer-only secret Noise returns true",
			mock: &models.Mock{
				Kind:  models.PostgresV3,
				Noise: []string{"^redacted-api-key$"},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: postgresv3.email",
					},
					PostgresV3: &models.PostgresV3Spec{
						Type: models.PostgresV3TypeQuery,
						Query: &models.PostgresV3QuerySpec{
							SQLNormalized: "SELECT id, email, api_key FROM users WHERE email = $1",
							BindValues:    models.PostgresV3Cells{models.NewValueCell("zqxk@wmbp.com")},
							Response: &models.PostgresV3Response{
								Rows: []models.PostgresV3Cells{{models.NewValueCell(int64(1)), models.NewValueCell("zqxk@wmbp.com"), models.NewValueCell("redacted-api-key")}},
							},
						},
					},
				},
			},
			want: true,
		},
		{
			name: "HTTP2 percent-encoded form body matches decoded Noise fake",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: http2.email",
						PIINoiseMetadataKey:  "1",
					},
					HTTP2Req:  &models.HTTP2Req{Method: "POST", URL: "/v1/messages", Body: "email=zqxk%40wmbp.com&note=hello"},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "HTTP2 plus-encoded form body matches decoded space in Noise fake",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^Jane Doe$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "name: http2.name",
						PIINoiseMetadataKey:  "1",
					},
					HTTP2Req:  &models.HTTP2Req{Method: "POST", URL: "/v1/profile", Body: "name=Jane+Doe"},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "HTTP2 Authorization Basic base64 is uncompared header and returns false",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: http2.email",
						PIINoiseMetadataKey:  "1",
					},
					HTTP2Req: &models.HTTP2Req{
						Method: "GET",
						URL:    "/rest/api/3/issue/100",
						Headers: map[string]string{
							"authorization": "Basic " + base64.StdEncoding.EncodeToString([]byte("zqxk@wmbp.com:tok")),
						},
					},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"id":"100"}`},
				},
			},
			want: false,
		},
		{
			name: "Basic auth base64 inside compared request body returns true",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method: "POST",
						URL:    "/v1/proxy",
						Body:   `{"upstream_auth":"Basic ` + base64.StdEncoding.EncodeToString([]byte("zqxk@wmbp.com:tok")) + `"}`,
					},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "JSON escaped slash in request body matches unescaped Noise fake",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^ab/cd$`},
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/v1/items", Body: `{"secret":"ab\/cd"}`},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "JSON unicode escape u003d in request body matches unescaped Noise fake",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^tok-abc=$`},
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/v1/items", Body: `{"secret":"tok-abc\u003d"}`},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "Noise pattern unaccounted for in both request and response fails closed",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^unaccounted-secret-xyz$`},
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/items/1"},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"id":1}`},
				},
			},
			want: true,
		},
		{
			name: "bare keployPII stamp with dropped request body returns true",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:         "v1:abc",
						piiUnmaskedMetadataKey: "body-unreadable-dropped",
					},
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/upload"},
					HTTPResp: &models.HTTPResp{StatusCode: 200},
				},
			},
			want: true,
		},
		{
			name: "bare keployPII stamp with response-only drop stays false",
			mock: &models.Mock{
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:         "v1:abc",
						piiUnmaskedMetadataKey: "response-body-unmasked-dropped",
					},
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: "https://api.example/items/1"},
					HTTPResp: &models.HTTPResp{StatusCode: 200},
				},
			},
			want: false,
		},
		{
			name: "default obfuscation HTTP1 Authorization Bearer anchored Noise returns false",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^Bearer kp_redacted_lookalike_9f8e7d6c5b4a$`},
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: "POST",
						URL:    "https://api.example/v1/orders/query",
						Header: map[string]string{
							"Authorization": "Bearer kp_redacted_lookalike_9f8e7d6c5b4a",
							"Content-Type":  "application/json",
						},
						Body: `{"customer_id":"1500001"}`,
					},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"rows":[]}`},
				},
			},
			want: false,
		},
		{
			name: "default obfuscation HTTP2 Authorization Bearer anchored Noise returns false",
			mock: &models.Mock{
				Kind:  models.HTTP2,
				Noise: []string{`^Bearer kp_redacted_lookalike_9f8e7d6c5b4a$`},
				Spec: models.MockSpec{
					HTTP2Req: &models.HTTP2Req{
						Method:    "POST",
						URL:       "/v2/orders/query",
						Authority: "api.example",
						Headers: map[string]string{
							"authorization": "Bearer kp_redacted_lookalike_9f8e7d6c5b4a",
							"content-type":  "application/json",
						},
						Body: `{"customer_id":"1500001"}`,
					},
					HTTP2Resp: &models.HTTP2Resp{StatusCode: 200, Body: `{"rows":[]}`},
				},
			},
			want: false,
		},
		{
			name: "default obfuscation gRPC authorization Bearer anchored Noise returns false",
			mock: &models.Mock{
				Kind:  models.GRPC_EXPORT,
				Noise: []string{`^Bearer kp_redacted_lookalike_9f8e7d6c5b4a$`},
				Spec: models.MockSpec{
					GRPCReq: &models.GrpcReq{
						Headers: models.GrpcHeaders{
							PseudoHeaders: map[string]string{":path": "/orders.Service/List"},
							OrdinaryHeaders: map[string]string{
								"authorization": "Bearer kp_redacted_lookalike_9f8e7d6c5b4a",
								"content-type":  "application/grpc",
							},
						},
						Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"customer_id":"1500001"}`},
					},
					GRPCResp: &models.GrpcResp{Body: models.GrpcLengthPrefixedMessage{DecodedData: `{"rows":[]}`}},
				},
			},
			want: false,
		},
		{
			name: "compared tenant header X-Tenant with masked Noise returns true",
			mock: &models.Mock{
				Kind:  models.HTTP,
				Noise: []string{`^masked-tenant-01$`},
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: "GET",
						URL:    "https://api.example/v1/items",
						Header: map[string]string{"X-Tenant": "masked-tenant-01"},
					},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			},
			want: true,
		},
		{
			name: "Pulsar json frame with base64 payloadData masked in request returns true",
			mock: &models.Mock{
				Kind:  models.Kind("Pulsar"),
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: pulsar.email",
						PIINoiseMetadataKey:  "1",
					},
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{
							Type: "json",
							Data: `{"type":"SEND","payloadData":"` + base64.StdEncoding.EncodeToString([]byte(`{"email":"zqxk@wmbp.com"}`)) + `","metadataData":"` + base64.StdEncoding.EncodeToString([]byte(`topic=orders`)) + `"}`,
						}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "json", Data: `{"type":"SEND_RECEIPT"}`}}},
					},
				},
			},
			want: true,
		},
		{
			name: "Pulsar json frame with base64 metadataData masked in request returns true",
			mock: &models.Mock{
				Kind:  models.Kind("Pulsar"),
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: pulsar.email",
						PIINoiseMetadataKey:  "1",
					},
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{
							Type: "json",
							Data: `{"type":"SEND","payloadData":"` + base64.StdEncoding.EncodeToString([]byte(`{"id":1}`)) + `","metadataData":"` + base64.StdEncoding.EncodeToString([]byte(`owner=zqxk@wmbp.com`)) + `"}`,
						}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{Type: "json", Data: `{"type":"SEND_RECEIPT"}`}}},
					},
				},
			},
			want: true,
		},
		{
			name: "Pulsar json frame with base64 payloadData masked in response only returns false",
			mock: &models.Mock{
				Kind:  models.Kind("Pulsar"),
				Noise: []string{`^zqxk@wmbp\.com$`},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:abc",
						PIIFieldsMetadataKey: "email: pulsar.email",
						PIINoiseMetadataKey:  "1",
					},
					GenericRequests: []models.Payload{
						{Message: []models.OutputBinary{{
							Type: "json",
							Data: `{"type":"FLOW","payloadData":"` + base64.StdEncoding.EncodeToString([]byte(`{"customer_id":"1500001"}`)) + `"}`,
						}}},
					},
					GenericResponses: []models.Payload{
						{Message: []models.OutputBinary{{
							Type: "json",
							Data: `{"type":"MESSAGE","payloadData":"` + base64.StdEncoding.EncodeToString([]byte(`{"email":"zqxk@wmbp.com"}`)) + `"}`,
						}}},
					},
				},
			},
			want: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasMaskedRequestValues(tc.mock); got != tc.want {
				t.Fatalf("HasMaskedRequestValues() = %v, want %v", got, tc.want)
			}
		})
	}

	t.Run("spilled response with unaccounted Noise fails closed", func(t *testing.T) {
		m := &models.Mock{
			Kind:  models.HTTP,
			Noise: []string{`^zqxk@wmbp\.com$`},
			Spec: models.MockSpec{
				HTTPReq: &models.HTTPReq{Method: "GET", URL: "https://api.example/users/1"},
			},
		}
		m.SetResponsePayloadHydrator(func() (models.SpilledResponse, error) {
			return models.SpilledResponse{}, nil
		})
		if !HasMaskedRequestValues(m) {
			t.Fatal("spilled response with unaccounted Noise must return true")
		}
	})

	t.Run("spilled response with Authorization-only Noise stays false", func(t *testing.T) {
		m := &models.Mock{
			Kind:  models.HTTP,
			Noise: []string{`^masked-bearer-tok-999$`},
			Spec: models.MockSpec{
				HTTPReq: &models.HTTPReq{
					Method: "GET",
					URL:    "https://api.example/users/1",
					Header: map[string]string{"Authorization": "Bearer masked-bearer-tok-999"},
				},
			},
		}
		m.SetResponsePayloadHydrator(func() (models.SpilledResponse, error) {
			return models.SpilledResponse{}, nil
		})
		if HasMaskedRequestValues(m) {
			t.Fatal("spilled response whose Noise is accounted for in Authorization header must return false")
		}
	})
}

func TestHasMaskedRequestValues_RealFormatVersions_DBAndKafka(t *testing.T) {
	resetMaskedReqCacheForTest()

	makeMySQL := func(name string, meta map[string]string, noise []string, reqSQL, respEmail string) *models.Mock {
		return &models.Mock{
			Name:  name,
			Kind:  models.MySQL,
			Noise: noise,
			Spec: models.MockSpec{
				Metadata: meta,
				MySQLRequests: []mysql.Request{
					{Message: &mysql.QueryPacket{Query: reqSQL}},
				},
				MySQLResponses: []mysql.Response{
					{
						Message: &mysql.TextResultSet{
							Columns: []*mysql.ColumnDefinition41{{Name: "email"}},
							Rows: []*mysql.TextRow{
								{Values: []mysql.ColumnEntry{{Type: mysql.FieldTypeString, Name: "email", Value: respEmail}}},
							},
						},
					},
				},
			},
		}
	}

	makePG := func(name string, meta map[string]string, noise []string, reqBind, respEmail string) *models.Mock {
		return &models.Mock{
			Name:  name,
			Kind:  models.PostgresV3,
			Noise: noise,
			Spec: models.MockSpec{
				Metadata: meta,
				PostgresV3: &models.PostgresV3Spec{
					Type: models.PostgresV3TypeQuery,
					Query: &models.PostgresV3QuerySpec{
						SQLNormalized: "SELECT id, email FROM users WHERE filter = $1",
						BindValues:    models.PostgresV3Cells{models.NewValueCell(reqBind)},
						Response: &models.PostgresV3Response{
							Rows: []models.PostgresV3Cells{{models.NewValueCell(int64(42)), models.NewValueCell(respEmail)}},
						},
					},
				},
			},
		}
	}

	makeKafka := func(name string, meta map[string]string, noise []string, reqBody, respBody string) *models.Mock {
		return &models.Mock{
			Name:  name,
			Kind:  models.Kind("Kafka"),
			Noise: noise,
			Spec: models.MockSpec{
				Metadata: meta,
				GenericRequests: []models.Payload{
					{Origin: models.FromClient, Message: []models.OutputBinary{{Type: "String", Data: reqBody}}},
				},
				GenericResponses: []models.Payload{
					{Origin: models.FromServer, Message: []models.OutputBinary{{Type: "String", Data: respBody}}},
				},
			},
		}
	}

	const (
		fakeEmail = "zqxk@wmbp.com"
		emailPat  = `^zqxk@wmbp\.com$`
		fakePhone = "+1-555-010-9876"
		phonePat  = `^\+1-555-010-9876$`
	)

	cases := []struct {
		name string
		mock *models.Mock
		want bool
	}{
		// --- v3.13.23 (wrote keployPIIFields without PII Noise patterns): always in doubt -> true ---
		{
			name: "v3.13.23 MySQL answer-only PII without Noise returns true (in doubt)",
			mock: makeMySQL("v31323-mysql-ans",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: mysql.email"},
				nil,
				"SELECT id, email FROM users WHERE customer_id = 1500001", fakeEmail),
			want: true,
		},
		{
			name: "v3.13.23 MySQL request-only PII without Noise returns true",
			mock: makeMySQL("v31323-mysql-req",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: mysql.email"},
				nil,
				"SELECT id FROM users WHERE email = 'zqxk@wmbp.com'", "plain"),
			want: true,
		},
		{
			name: "v3.13.23 MySQL both PII without Noise returns true",
			mock: makeMySQL("v31323-mysql-both",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: mysql.email"},
				nil,
				"SELECT id, email FROM users WHERE email = 'zqxk@wmbp.com'", fakeEmail),
			want: true,
		},
		{
			name: "v3.13.23 Kafka answer-only PII without Noise returns true (in doubt)",
			mock: makeKafka("v31323-kafka-ans",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: kafka.email"},
				nil,
				`{"api":"Fetch","customer_id":"1500001"}`, `{"email":"zqxk@wmbp.com"}`),
			want: true,
		},
		{
			name: "v3.13.23 Kafka request-only PII without Noise returns true",
			mock: makeKafka("v31323-kafka-req",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: kafka.email"},
				nil,
				`{"api":"Produce","email":"zqxk@wmbp.com"}`, `{"status":"ok"}`),
			want: true,
		},
		{
			name: "v3.13.23 Kafka both PII without Noise returns true",
			mock: makeKafka("v31323-kafka-both",
				map[string]string{PIIMetadataKey: "v1:legacy23", PIIFieldsMetadataKey: "email: kafka.email"},
				nil,
				`{"api":"Produce","email":"zqxk@wmbp.com"}`, `{"email":"zqxk@wmbp.com"}`),
			want: true,
		},

		// --- v3.13.25 (wrote PII Noise patterns, unsided keployPIIFields, NO keployPIINoise) ---
		{
			name: "v3.13.25 MySQL answer-only PII with Noise in answer returns false",
			mock: makeMySQL("v31325-mysql-ans",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: mysql.email"},
				[]string{emailPat},
				"SELECT id, email FROM users WHERE customer_id = 1500001", fakeEmail),
			want: false,
		},
		{
			name: "v3.13.25 MySQL request-only PII with Noise in request returns true",
			mock: makeMySQL("v31325-mysql-req",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: mysql.email"},
				[]string{emailPat},
				"SELECT id FROM users WHERE email = 'zqxk@wmbp.com'", "plain"),
			want: true,
		},
		{
			name: "v3.13.25 MySQL both request and answer PII returns true",
			mock: makeMySQL("v31325-mysql-both",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: mysql.email,phone: mysql.phone"},
				[]string{emailPat, phonePat},
				"SELECT id, email FROM users WHERE phone = '+1-555-010-9876'", fakeEmail),
			want: true,
		},
		{
			name: "v3.13.25 Postgres answer-only PII with Noise in answer returns false",
			mock: makePG("v31325-pg-ans",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: postgresv3.email"},
				[]string{emailPat},
				"1500001", fakeEmail),
			want: false,
		},
		{
			name: "v3.13.25 Kafka answer-only PII with Noise in answer returns false",
			mock: makeKafka("v31325-kafka-ans",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: email"},
				[]string{emailPat},
				`{"api":"Fetch","customer_id":"1500001"}`, `{"email":"zqxk@wmbp.com"}`),
			want: false,
		},
		{
			name: "v3.13.25 Kafka request-only PII with Noise in request returns true",
			mock: makeKafka("v31325-kafka-req",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: email"},
				[]string{emailPat},
				`{"api":"Produce","email":"zqxk@wmbp.com"}`, `{"status":"ok"}`),
			want: true,
		},
		{
			name: "v3.13.25 Kafka both request and answer PII returns true",
			mock: makeKafka("v31325-kafka-both",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: email,phone: phone"},
				[]string{emailPat, phonePat},
				`{"api":"Produce","phone":"+1-555-010-9876"}`, `{"email":"zqxk@wmbp.com"}`),
			want: true,
		},
		{
			name: "v3.13.25 Kafka answer-only PII with unplaced Noise (in neither) returns true",
			mock: makeKafka("v31325-kafka-neither",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: email"},
				[]string{emailPat},
				`{"api":"Fetch","customer_id":"1500001"}`, `{"status":"ok"}`),
			want: true,
		},
		{
			name: "v3.13.25 MySQL 2 keployPIIFields entries with only 1 Noise pattern returns true (field missing pattern)",
			mock: makeMySQL("v31325-mysql-missing-pat",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: mysql.email,phone: mysql.phone"},
				[]string{emailPat},
				"SELECT id, email FROM users WHERE customer_id = 1500001", fakeEmail),
			want: true,
		},
		{
			name: "v3.13.25 Kafka explicit kafka.response.email label returns false",
			mock: makeKafka("v31325-kafka-resp-label",
				map[string]string{PIIMetadataKey: "v1:rel25", PIIFieldsMetadataKey: "email: kafka.response.email"},
				[]string{emailPat},
				`{"api":"Fetch","customer_id":"1500001"}`, `{"email":"zqxk@wmbp.com"}`),
			want: false,
		},

		// --- Join base (with keployPIINoise: "1") ---
		{
			name: "join-base MySQL answer-only with keployPIINoise=1 returns false",
			mock: makeMySQL("join-mysql-ans",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: mysql.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				"SELECT id, email FROM users WHERE customer_id = 1500001", fakeEmail),
			want: false,
		},
		{
			name: "join-base MySQL request-only with keployPIINoise=1 returns true",
			mock: makeMySQL("join-mysql-req",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: mysql.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				"SELECT id FROM users WHERE email = 'zqxk@wmbp.com'", "plain"),
			want: true,
		},
		{
			name: "join-base MySQL both with keployPIINoise=1 returns true",
			mock: makeMySQL("join-mysql-both",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: mysql.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				"SELECT id, email FROM users WHERE email = 'zqxk@wmbp.com'", fakeEmail),
			want: true,
		},
		{
			name: "join-base Kafka answer-only with keployPIINoise=1 returns false",
			mock: makeKafka("join-kafka-ans",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: kafka.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				`{"api":"Fetch","customer_id":"1500001"}`, `{"email":"zqxk@wmbp.com"}`),
			want: false,
		},
		{
			name: "join-base Kafka request-only with keployPIINoise=1 returns true",
			mock: makeKafka("join-kafka-req",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: kafka.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				`{"api":"Produce","email":"zqxk@wmbp.com"}`, `{"status":"ok"}`),
			want: true,
		},
		{
			name: "join-base Kafka both with keployPIINoise=1 returns true",
			mock: makeKafka("join-kafka-both",
				map[string]string{PIIMetadataKey: "v1:join", PIIFieldsMetadataKey: "email: kafka.email", PIINoiseMetadataKey: "1"},
				[]string{emailPat},
				`{"api":"Produce","email":"zqxk@wmbp.com"}`, `{"email":"zqxk@wmbp.com"}`),
			want: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := HasMaskedRequestValues(tc.mock); got != tc.want {
				t.Fatalf("HasMaskedRequestValues(%s) = %v, want %v", tc.name, got, tc.want)
			}
		})
	}
}

func TestHasMaskedRequestValues_SpilledAnswerReadOnce(t *testing.T) {
	resetMaskedReqCacheForTest()

	var hydratorCalls atomic.Int64
	m := &models.Mock{
		Name:  "spilled-on-disk-answer-only",
		Kind:  models.HTTP,
		Noise: []string{`^zqxk@wmbp\.com$`},
		Spec: models.MockSpec{
			Metadata: map[string]string{
				PIIMetadataKey:       "v1:9f86d081884c7d65",
				PIIFieldsMetadataKey: "email: body.email",
			},
			HTTPReq: &models.HTTPReq{
				Method: "GET",
				URL:    "https://api.example/users/1500001",
			},
		},
	}
	m.SetResponsePayloadHydrator(func() (models.SpilledResponse, error) {
		hydratorCalls.Add(1)
		return models.SpilledResponse{
			HTTP: &models.HTTPResp{
				StatusCode: 200,
				Body:       `{"customer_id":1500001,"email":"zqxk@wmbp.com"}`,
			},
		}, nil
	})

	const callers = 200
	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	var bad atomic.Int64
	for i := 0; i < callers; i++ {
		go func() {
			defer wg.Done()
			<-start
			if HasMaskedRequestValues(m) {
				bad.Add(1)
			}
		}()
	}
	close(start)
	wg.Wait()

	if bad.Load() != 0 {
		t.Fatalf("expected false for all %d callers, got %d true", callers, bad.Load())
	}
	if calls := hydratorCalls.Load(); calls != 1 {
		t.Fatalf("spilled answer must be read from disk once, got %d reads", calls)
	}
	if !m.HasSpilledResponse() || m.Spec.HTTPResp != nil {
		t.Fatal("PeekSpilledResponse must not mutate or retain HTTPResp on the Mock")
	}
}

func TestHasMaskedRequestValues_200CallersX9000Recordings_OncePerRecording(t *testing.T) {
	resetMaskedReqCacheForTest()

	const (
		numRecs = 9000
		callers = 200
	)
	mocks := make([]*models.Mock, numRecs)
	want := make([]bool, numRecs)
	maskedCount := 0
	for i := 0; i < numRecs; i++ {
		switch i % 5 {
		case 0: // plain unmasked
			mocks[i] = &models.Mock{
				Name: fmt.Sprintf("rec-%05d", i),
				Kind: models.HTTP,
				Spec: models.MockSpec{
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: fmt.Sprintf("https://api.example/c/%d", i)},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			}
			want[i] = false
		case 1: // bare keployPII stamp
			mocks[i] = &models.Mock{
				Name: fmt.Sprintf("rec-%05d", i),
				Kind: models.HTTP,
				Spec: models.MockSpec{
					Metadata: map[string]string{PIIMetadataKey: "v1:9f86d081884c7d65"},
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: fmt.Sprintf("https://api.example/c/%d", i)},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			}
			want[i] = false
		case 2: // answer-only masked (v3.13.25 unsided label)
			maskedCount++
			email := fmt.Sprintf("zqxk%05d@wmbp.com", i)
			mocks[i] = &models.Mock{
				Name:  fmt.Sprintf("rec-%05d", i),
				Kind:  models.HTTP,
				Noise: []string{fmt.Sprintf(`^zqxk%05d@wmbp\.com$`, i)},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:9f86d081884c7d65",
						PIIFieldsMetadataKey: "email: body.email",
					},
					HTTPReq:  &models.HTTPReq{Method: "GET", URL: fmt.Sprintf("https://api.example/c/%d", i)},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: fmt.Sprintf(`{"email":"%s"}`, email)},
				},
			}
			want[i] = false
		case 3: // Bearer Authorization masked (uncompared header)
			maskedCount++
			tok := fmt.Sprintf("Bearer tok%05dxyz", i)
			mocks[i] = &models.Mock{
				Name:  fmt.Sprintf("rec-%05d", i),
				Kind:  models.HTTP,
				Noise: []string{fmt.Sprintf(`^Bearer tok%05dxyz$`, i)},
				Spec: models.MockSpec{
					HTTPReq: &models.HTTPReq{
						Method: "GET",
						URL:    fmt.Sprintf("https://api.example/c/%d", i),
						Header: map[string]string{"Authorization": tok},
					},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			}
			want[i] = false
		default: // request-masked
			maskedCount++
			email := fmt.Sprintf("req%05d@wmbp.com", i)
			mocks[i] = &models.Mock{
				Name:  fmt.Sprintf("rec-%05d", i),
				Kind:  models.HTTP,
				Noise: []string{fmt.Sprintf(`^req%05d@wmbp\.com$`, i)},
				Spec: models.MockSpec{
					Metadata: map[string]string{
						PIIMetadataKey:       "v1:9f86d081884c7d65",
						PIIFieldsMetadataKey: "email: request.body.email",
					},
					HTTPReq:  &models.HTTPReq{Method: "POST", URL: "https://api.example/c", Body: fmt.Sprintf(`{"email":"%s"}`, email)},
					HTTPResp: &models.HTTPResp{StatusCode: 200, Body: `{"ok":true}`},
				},
			}
			want[i] = true
		}
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(callers)
	var mismatches atomic.Int64
	t0 := time.Now()
	for c := 0; c < callers; c++ {
		go func(offset int) {
			defer wg.Done()
			<-start
			for j := 0; j < numRecs; j++ {
				idx := (j + offset) % numRecs
				if HasMaskedRequestValues(mocks[idx]) != want[idx] {
					mismatches.Add(1)
				}
			}
		}(c * 37)
	}
	close(start)
	wg.Wait()
	coldDur := time.Since(t0)

	if mismatches.Load() != 0 {
		t.Fatalf("got %d verdict mismatches across %dx%d calls", mismatches.Load(), callers, numRecs)
	}
	searches := maskedReqFullSearches.Load()
	if searches > int64(numRecs) {
		t.Fatalf("full searches = %d, want <= %d", searches, numRecs)
	}
	if searches > int64(maskedCount) {
		t.Fatalf("full searches = %d, want <= maskedCount (%d)", searches, maskedCount)
	}

	// Warm pass: zero additional full searches and zero allocations per call.
	beforeWarm := maskedReqFullSearches.Load()
	allocsWarm := testing.AllocsPerRun(100, func() {
		_ = HasMaskedRequestValues(mocks[2])
		_ = HasMaskedRequestValues(mocks[3])
		_ = HasMaskedRequestValues(mocks[4])
	})
	if afterWarm := maskedReqFullSearches.Load(); afterWarm != beforeWarm {
		t.Fatalf("warm pass triggered %d extra full searches", afterWarm-beforeWarm)
	}
	t.Logf("200x9000 cold=%v fullSearches=%d (masked=%d/%d) warmAllocsPer3Calls=%.1f",
		coldDur, searches, maskedCount, numRecs, allocsWarm)
}

func BenchmarkHasMaskedRequestValues_WarmVsBaseline(b *testing.B) {
	resetMaskedReqCacheForTest()
	const numRecs = 9000
	mocks := make([]*models.Mock, numRecs)
	prestamped := make([]*models.Mock, numRecs)
	for i := 0; i < numRecs; i++ {
		email := fmt.Sprintf("zqxk%05d@wmbp.com", i)
		m := &models.Mock{
			Name:  fmt.Sprintf("bench-%05d", i),
			Kind:  models.HTTP,
			Noise: []string{fmt.Sprintf(`^zqxk%05d@wmbp\.com$`, i)},
			Spec: models.MockSpec{
				Metadata: map[string]string{
					PIIMetadataKey:       "v1:9f86d081884c7d65",
					PIIFieldsMetadataKey: "email: body.email",
				},
				HTTPReq:  &models.HTTPReq{Method: "GET", URL: fmt.Sprintf("https://api.example/c/%d", i)},
				HTTPResp: &models.HTTPResp{StatusCode: 200, Body: fmt.Sprintf(`{"email":"%s"}`, email)},
			},
		}
		mocks[i] = m
		cp := m.ShallowCopy()
		cp.SetCachedMaskedRequestValues(false)
		prestamped[i] = cp
	}
	// Warm the in-memory weak cache once (mirrors index build).
	for _, m := range mocks {
		_ = HasMaskedRequestValues(m)
	}

	b.Run("baseline_HasProvenMasks", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = HasProvenMasks(mocks[i%numRecs])
		}
	})
	b.Run("prestamped_DiskMocks_HasMaskedRequestValues", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = HasMaskedRequestValues(prestamped[i%numRecs])
		}
	})
	b.Run("cached_inmemory_HasMaskedRequestValues", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_ = HasMaskedRequestValues(mocks[i%numRecs])
		}
	})
}
