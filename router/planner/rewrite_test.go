package planner

import (
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/pkg/models/kr"
	"github.com/pg-sharding/spqr/pkg/plan"
	"github.com/pg-sharding/spqr/pkg/planopts"
	"github.com/pg-sharding/spqr/router/rfqn"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestUpdate2DeleteQuery(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		name     string
		query    string
		expected string
		rel      *rfqn.RelationFQN
		wantErr  bool
	}

	for _, tt := range []tcase{
		{
			name:     "plain update",
			query:    "UPDATE rel SET i = i + 1 WHERE j = 23 OR k = 312",
			rel:      rfqn.RelationFQNFromFullName("public", "rel"),
			expected: `DELETE FROM "public.rel" WHERE j = 23 OR k = 312`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			result, err := RewriteUpdateToDelete(tt.query, tt.rel)

			if tt.wantErr && err == nil {
				t.Errorf("ModifyQuery/%s expected error, got nil. Plan: %+v", tt.name, result)
				return
			}

			if err != nil {
				if (err != nil) != tt.wantErr {
					t.Errorf("ModifyQuery/%s error = %v, wantErr %v", tt.name, err, tt.wantErr)
				}
				return
			}

			assert.Equal(tt.expected, result)
		})
	}
}

func TestModifyQuery(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		name     string
		query    string
		colname  string
		nextval  int64
		expected string
		wantErr  bool
	}

	for _, tt := range []tcase{
		{
			name:     "InsertWithColumns",
			query:    "INSERT INTO test_table (col1, col2) VALUES (1, 2);",
			colname:  "col3",
			nextval:  42,
			expected: "INSERT INTO test_table (col3, col1, col2) VALUES (42, 1, 2);",
			wantErr:  false,
		},
		{
			name:     "InsertWithoutColumns",
			query:    "INSERT INTO test_table VALUES (1, 2);",
			colname:  "col3",
			nextval:  42,
			expected: "",
			wantErr:  true,
		},
		{
			name:     "InsertEmptyValues",
			query:    "INSERT INTO test_table (col1, col2) VALUES;",
			colname:  "col3",
			nextval:  42,
			expected: "",
			wantErr:  true,
		},
		{
			name:     "InsertSingleColumn",
			query:    "INSERT INTO test_table (col1) VALUES (1);",
			colname:  "col2",
			nextval:  99,
			expected: "INSERT INTO test_table (col2, col1) VALUES (99, 1);",
			wantErr:  false,
		},
		{
			name:     "InsertSingleColumn",
			query:    "INSERT INTO test_table (col1) VALUES (1),(2);",
			colname:  "col2",
			nextval:  99,
			expected: "INSERT INTO test_table (col2, col1) VALUES (99, 1), (100, 2);",
			wantErr:  false,
		},
		{
			name:     "InsertSingleColumn",
			query:    "INSERT INTO test_table (col1,col3) VALUES (1,19),(2,20);",
			colname:  "col2",
			nextval:  99,
			expected: "INSERT INTO test_table (col2, col1,col3) VALUES (99, 1,19), (100, 2,20);",
			wantErr:  false,
		},
		{
			name:     "NotAnInsertStatement",
			query:    "SELECT 1",
			colname:  "col2",
			nextval:  99,
			expected: "",
			wantErr:  true,
		},
		{
			name:     "Comment",
			query:    "--ping;",
			colname:  "col2",
			nextval:  99,
			expected: "",
			wantErr:  true,
		},
		{
			name:     "InsertWithReturningClause",
			query:    "INSERT INTO meta.campaigns_ocb_rate (campaign_id, rates, updated_at) VALUES ($1, $2, $3::timestamp) RETURNING meta.campaigns_ocb_rate.id;",
			colname:  "created_at",
			nextval:  1234567890,
			expected: "INSERT INTO meta.campaigns_ocb_rate (created_at, campaign_id, rates, updated_at) VALUES (1234567890, $1, $2, $3::timestamp) RETURNING meta.campaigns_ocb_rate.id;",
			wantErr:  false,
		},
		{
			name:     "InsertWithArrayAndReturningClause",
			query:    `INSERT INTO meta.strategies (campaign_id, strategy_template_id, order_num, weight, variables, name, is_deleted, target_groups, target_groups_exclude, dynamic_params, updated_at, created_at) VALUES ($1, $2, $3, $4, $5, $6, $7, ARRAY[$8]::INTEGER[], ARRAY[$9]::INTEGER[], $10, $11::timestamp, $12::timestamp) RETURNING meta.strategies.id;`,
			colname:  "created_by",
			nextval:  987654321,
			expected: `INSERT INTO meta.strategies (created_by, campaign_id, strategy_template_id, order_num, weight, variables, name, is_deleted, target_groups, target_groups_exclude, dynamic_params, updated_at, created_at) VALUES (987654321, $1, $2, $3, $4, $5, $6, $7, ARRAY[$8]::INTEGER[], ARRAY[$9]::INTEGER[], $10, $11::timestamp, $12::timestamp) RETURNING meta.strategies.id;`,
			wantErr:  false,
		},
		{
			name: "ComplexInsert",
			query: `INSERT INTO meta.campaigns
  (
    uuid,
    title,
    hyphenated_title,
    subtitle,
    is_active,
    is_personal,
    date_start,
    date_end,
    age_rating,
    groups,
    order_num,
    block_conditions_show,
    block_conditions_content,
    block_full_conditions_show,
    block_full_conditions_content,
    block_juridical_conditions_show,
    block_juridical_conditions_content,
    block_retailers_show,
    block_retailers_content,
    block_coupon_retailer_show,
    block_coupon_conditions_show,
    block_extra_conditions_show,
    block_badge_show,
    customer,
    slug,
    meta_type,
    budget_spent,
    is_promo,
    campaign_type,
    properties,
    is_bomb,
    display_content,
    external_id
  )
VALUES
  (
    '1916538f-b795-4eec-a277-913d2282218e'::uuid,
    'Продам гараж',
    'Продам гараж',
    'default',
    true,
    false,
    '2025-10-07T18:16:02.556572+00:00'::timestamptz,
    '2025-10-09T18:16:02.556587+00:00'::timestamptz,
    0,
    ARRAY [8,7]::INTEGER[],
    799999,
    true,
    '<ul>\n <li>Lorem ipsum dolor sit amet</li>\n <li>Consectetur adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat</li>\n</ul>\n',,
    true,
    '<h2>Lorem ipsum dolor sit amet</h2>\n<ol>\n <li>Consectetur adipiscing elit.</li>\n <li>Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat.</li>\n <li>Duis aute irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur.</li>\n</ol>\n',
    true,
    '<h2>Lorem ipsum dolor sit amet</h2>\n<ul>\n <li>Consectetur adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat.</li>\n</ul>\n<h2>Duis aute irure dolor in reprehenderit</h2>\n<ul>\n <li>Velit esse cillum dolore eu fugiat nulla pariatur.</li>\n <li>Excepteur sint occaecat cupidatat non proident sunt in culpa qui officia deserunt mollit anim id est laborum.</li>\n <li>Sed ut perspiciatis unde omnis iste natus error sit voluptatem accusantium doloremque laudantium.</li>\n <li>Nemo enim ipsam voluptatem quia voluptas sit aspernatur aut odit aut fugit.</li>\n</ul>\n<h2>Neque porro quisquam est qui dolorem ipsum</h2>\n<ul>\n <li>Quis autem vel eum iure reprehenderit qui in ea voluptate velit esse quam nihil molestiae consequatur <a href="https://example.com" target="_blank" rel="nofollow noopener">Lorem ipsum dolor sit amet</a>.</li>\n <li>Vel illum qui dolorem eum fugiat quo voluptas nulla pariatur.</li>\n <li>Ut enim ad minima veniam quis nostrum exercitationem ullam corporis suscipit laboriosam nisi ut aliquid ex ea commodi consequatur.</li>\n <li>Quis autem vel eum iure reprehenderit qui in ea voluptate velit esse quam nihil molestiae consequatur <a href="https://example.com/details" target="_blank" rel="nofollow noopener">Ut enim ad minim veniam</a>.</li>\n</ul>\n',
    false,
    '{}'::INTEGER[],
    false,
    false,
    false,
    false,
    NULL,
    '1916538f-b795-4eec-a277-913d2282218e',
    'IMMEDIATE',
    0,
    false,
    'ONLINE',
    '{
      "images": {
        "sq_image_url": {
          "real_s3": "ocb/epn_12345/1.jpeg",
          "dyn": "http://leo.ru/dyn/cr/ocb/epn_12345/1.jpeg"
        }
      },
      "online": {
        "id": "12345",
        "source": "EPN",
        "conditions": [
          {
            "title": "title",
            "new": {
              "from": 5.0,
              "to": 20.0,
              "type": "PERCENT"
            },
            "old": {
              "from": 5.0,
              "to": 15.0,
              "type": "PERCENT"
            }
          },
          {
            "title": "title",
            "new": {
              "from": 10.0,
              "to": 20.0,
              "type": "PERCENT"
            },
            "old": {
              "from": 10.0,
              "to": 15.0,
              "type": "PERCENT"
            }
          }
        ],
        "transfer_link": {
          "query": {
            "sub1": "user_id",
            "sub2": "campaign_id"
          },
          "base_url": "https://ex.com"
        },
        "offer_help_text": null,
        "store_description": "## 1"
      },
      "search": {
        "key_words": null
      },
      "btl_banner_bonus_image": "cb/default.png",
      "btl_banner_bonus_style": "background: #FFCCAC;",
      "btl_banner_bonus_content_style": "color: #FFFFFF;",
      "btl_active": true,
      "btl_action": "redirectToEpn",
      "btl_gift_url": "https://ex.com/?sub2=1916538f-b795-4eec-a277-913d2282218e"
    }',
    false,
    '{
      "meta": {
        "fullRules": {
          "tpl": "section",
          "params": {
            "blocks": [
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              },
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2",
                    "item3",
                    "item4"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              },
              {
                "tpl": "list",
                "params": {
                  "items": [
                    {
                      "tpl": "raw",
                      "params": {
                        "value": "value"
                      }
                    },
                    "param1",
                    "param2",
                    {
                      "tpl": "raw",
                      "params": {
                        "value": "value"
                      }
                    }
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              }
            ]
          }
        },
        "howTo": {
          "tpl": "section",
          "params": {
            "blocks": [
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2",
                    "item3",
                    "item4"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "ordered"
                }
              }
            ]
          }
        }
      },
      "blocks": [
        {
          "tpl": "cb:bannerBonus",
          "key": "btl",
          "params": {
            "title": {
              "tpl": "string",
              "params": {
                "value": "value"
              }
            },
            "content": [
              {
                "tpl": "raw",
                "params": {
                  "value": "<p>value</p>"
                }
              },
              {
                "tpl": "button",
                "params": {
                  "text": "text",
                  "href": "https://ex.com/?sub2=1916538f-b795-4eec-a277-913d2282218e",
                  "style": "color: #000000; background: #ffffff; width: 100%;",
                  "action": "redirectToEpn"
                }
              }
            ],
            "style": "background: radial-gradient(50% 70.08% at 50% 29.92%, rgba(255, 255, 255, 0.32) 0%, rgba(255, 255, 255, 0) 76.08%), #FFCCAC;",
            "contentStyle": "color: #FFFFFF;",
            "imageUrl": "http://leo.ru/dyn/re/cb/default.png"
          }
        },
        {
          "tpl": "list",
          "params": {
            "items": [
              "item1",
              "item2",
              "item3"
            ],
            "titleLevel": 2,
            "title": "title"
          },
          "key": "conditions"
        }
      ],
      "labels": [
        {
          "value": 12,
          "type": "internal"
        }
      ]
    }',
    'online.EPN.12345'
  )
RETURNING meta.campaigns.id, meta.campaigns.uuid, meta.campaigns.title, meta.campaigns.properties`,
			colname: "id",
			nextval: 42,
			expected: `INSERT INTO meta.campaigns
  (id,
    uuid,
    title,
    hyphenated_title,
    subtitle,
    is_active,
    is_personal,
    date_start,
    date_end,
    age_rating,
    groups,
    order_num,
    block_conditions_show,
    block_conditions_content,
    block_full_conditions_show,
    block_full_conditions_content,
    block_juridical_conditions_show,
    block_juridical_conditions_content,
    block_retailers_show,
    block_retailers_content,
    block_coupon_retailer_show,
    block_coupon_conditions_show,
    block_extra_conditions_show,
    block_badge_show,
    customer,
    slug,
    meta_type,
    budget_spent,
    is_promo,
    campaign_type,
    properties,
    is_bomb,
    display_content,
    external_id
  )
VALUES
  (42,
    '1916538f-b795-4eec-a277-913d2282218e'::uuid,
    'Продам гараж',
    'Продам гараж',
    'default',
    true,
    false,
    '2025-10-07T18:16:02.556572+00:00'::timestamptz,
    '2025-10-09T18:16:02.556587+00:00'::timestamptz,
    0,
    ARRAY [8,7]::INTEGER[],
    799999,
    true,
    '<ul>\n <li>Lorem ipsum dolor sit amet</li>\n <li>Consectetur adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat</li>\n</ul>\n',,
    true,
    '<h2>Lorem ipsum dolor sit amet</h2>\n<ol>\n <li>Consectetur adipiscing elit.</li>\n <li>Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat.</li>\n <li>Duis aute irure dolor in reprehenderit in voluptate velit esse cillum dolore eu fugiat nulla pariatur.</li>\n</ol>\n',
    true,
    '<h2>Lorem ipsum dolor sit amet</h2>\n<ul>\n <li>Consectetur adipiscing elit sed do eiusmod tempor incididunt ut labore et dolore magna aliqua.</li>\n <li>Ut enim ad minim veniam quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat.</li>\n</ul>\n<h2>Duis aute irure dolor in reprehenderit</h2>\n<ul>\n <li>Velit esse cillum dolore eu fugiat nulla pariatur.</li>\n <li>Excepteur sint occaecat cupidatat non proident sunt in culpa qui officia deserunt mollit anim id est laborum.</li>\n <li>Sed ut perspiciatis unde omnis iste natus error sit voluptatem accusantium doloremque laudantium.</li>\n <li>Nemo enim ipsam voluptatem quia voluptas sit aspernatur aut odit aut fugit.</li>\n</ul>\n<h2>Neque porro quisquam est qui dolorem ipsum</h2>\n<ul>\n <li>Quis autem vel eum iure reprehenderit qui in ea voluptate velit esse quam nihil molestiae consequatur <a href="https://example.com" target="_blank" rel="nofollow noopener">Lorem ipsum dolor sit amet</a>.</li>\n <li>Vel illum qui dolorem eum fugiat quo voluptas nulla pariatur.</li>\n <li>Ut enim ad minima veniam quis nostrum exercitationem ullam corporis suscipit laboriosam nisi ut aliquid ex ea commodi consequatur.</li>\n <li>Quis autem vel eum iure reprehenderit qui in ea voluptate velit esse quam nihil molestiae consequatur <a href="https://example.com/details" target="_blank" rel="nofollow noopener">Ut enim ad minim veniam</a>.</li>\n</ul>\n',
    false,
    '{}'::INTEGER[],
    false,
    false,
    false,
    false,
    NULL,
    '1916538f-b795-4eec-a277-913d2282218e',
    'IMMEDIATE',
    0,
    false,
    'ONLINE',
    '{
      "images": {
        "sq_image_url": {
          "real_s3": "ocb/epn_12345/1.jpeg",
          "dyn": "http://leo.ru/dyn/cr/ocb/epn_12345/1.jpeg"
        }
      },
      "online": {
        "id": "12345",
        "source": "EPN",
        "conditions": [
          {
            "title": "title",
            "new": {
              "from": 5.0,
              "to": 20.0,
              "type": "PERCENT"
            },
            "old": {
              "from": 5.0,
              "to": 15.0,
              "type": "PERCENT"
            }
          },
          {
            "title": "title",
            "new": {
              "from": 10.0,
              "to": 20.0,
              "type": "PERCENT"
            },
            "old": {
              "from": 10.0,
              "to": 15.0,
              "type": "PERCENT"
            }
          }
        ],
        "transfer_link": {
          "query": {
            "sub1": "user_id",
            "sub2": "campaign_id"
          },
          "base_url": "https://ex.com"
        },
        "offer_help_text": null,
        "store_description": "## 1"
      },
      "search": {
        "key_words": null
      },
      "btl_banner_bonus_image": "cb/default.png",
      "btl_banner_bonus_style": "background: #FFCCAC;",
      "btl_banner_bonus_content_style": "color: #FFFFFF;",
      "btl_active": true,
      "btl_action": "redirectToEpn",
      "btl_gift_url": "https://ex.com/?sub2=1916538f-b795-4eec-a277-913d2282218e"
    }',
    false,
    '{
      "meta": {
        "fullRules": {
          "tpl": "section",
          "params": {
            "blocks": [
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              },
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2",
                    "item3",
                    "item4"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              },
              {
                "tpl": "list",
                "params": {
                  "items": [
                    {
                      "tpl": "raw",
                      "params": {
                        "value": "value"
                      }
                    },
                    "param1",
                    "param2",
                    {
                      "tpl": "raw",
                      "params": {
                        "value": "value"
                      }
                    }
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "unordered"
                }
              }
            ]
          }
        },
        "howTo": {
          "tpl": "section",
          "params": {
            "blocks": [
              {
                "tpl": "list",
                "params": {
                  "items": [
                    "item1",
                    "item2",
                    "item3",
                    "item4"
                  ],
                  "title": "title",
                  "titleLevel": 2,
                  "type": "ordered"
                }
              }
            ]
          }
        }
      },
      "blocks": [
        {
          "tpl": "cb:bannerBonus",
          "key": "btl",
          "params": {
            "title": {
              "tpl": "string",
              "params": {
                "value": "value"
              }
            },
            "content": [
              {
                "tpl": "raw",
                "params": {
                  "value": "<p>value</p>"
                }
              },
              {
                "tpl": "button",
                "params": {
                  "text": "text",
                  "href": "https://ex.com/?sub2=1916538f-b795-4eec-a277-913d2282218e",
                  "style": "color: #000000; background: #ffffff; width: 100%;",
                  "action": "redirectToEpn"
                }
              }
            ],
            "style": "background: radial-gradient(50% 70.08% at 50% 29.92%, rgba(255, 255, 255, 0.32) 0%, rgba(255, 255, 255, 0) 76.08%), #FFCCAC;",
            "contentStyle": "color: #FFFFFF;",
            "imageUrl": "http://leo.ru/dyn/re/cb/default.png"
          }
        },
        {
          "tpl": "list",
          "params": {
            "items": [
              "item1",
              "item2",
              "item3"
            ],
            "titleLevel": 2,
            "title": "title"
          },
          "key": "conditions"
        }
      ],
      "labels": [
        {
          "value": 12,
          "type": "internal"
        }
      ]
    }',
    'online.EPN.12345'
  )
RETURNING meta.campaigns.id, meta.campaigns.uuid, meta.campaigns.title, meta.campaigns.properties`,
		},
	} {
		startV := tt.nextval
		t.Run(tt.name, func(t *testing.T) {
			result, err := RewriteReferenceRelationAutoIncInsert(tt.query, tt.colname, func() (string, error) {
				ret := startV
				startV++

				return fmt.Sprintf("%d", ret), nil
			})

			if tt.wantErr && err == nil {
				t.Errorf("ModifyQuery/%s expected error, got nil. Query: %s", tt.name, result)
				return
			}

			if err != nil {
				if (err != nil) != tt.wantErr {
					t.Errorf("ModifyQuery/%s error = %v, wantErr %v", tt.name, err, tt.wantErr)
				}
				return
			}

			assert.Equal(tt.expected, result)
		})
	}
}

func parseValuesClause(t testing.TB, query, cteName string) *lyx.ValueClause {
	t.Helper()
	stmts, _, err := lyx.Parse(query)
	require.NoError(t, err)

	var withClause []*lyx.CommonTableExpr
	switch stmt := stmts[0].(type) {
	case *lyx.Insert:
		if cteName == "" {
			values, ok := stmt.SubSelect.(*lyx.ValueClause)
			require.True(t, ok)
			return values
		}
		withClause = stmt.WithClause
	case *lyx.Select:
		withClause = stmt.WithClause
	case *lyx.ValueClause:
		return stmt
	}
	for _, cte := range withClause {
		if cte.Name == cteName {
			values, ok := cte.SubQuery.(*lyx.ValueClause)
			require.True(t, ok)
			return values
		}
	}
	t.Fatalf("VALUES clause for CTE %q not found", cteName)
	return nil
}

func TestModifyDistributedInsertQuery(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		name     string
		query    string
		expected plan.Plan
		shs      []kr.ShardKey
		wantErr  bool
	}

	for _, tt := range []tcase{
		{
			name:  "BatchInsert",
			query: "INSERT INTO test_table (col1, col2) VALUES (1, 2), (101, 102);",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO test_table (col1, col2) VALUES (1, 2);`,
					"sh2": `INSERT INTO test_table (col1, col2) VALUES (101, 102);`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			name:  "BatchInsert",
			query: "INSERT INTO test_table VALUES (1, 2), (101, 102);",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO test_table VALUES (1, 2);`,
					"sh2": `INSERT INTO test_table VALUES (101, 102);`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			name:  "BatchInsert",
			query: "INSERT INTO test_table (col1, col2) VALUES (1, 2), (101, 102), (200, 2), (330,3), (4404, 4);",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
				{
					Name: "sh1",
				},
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO test_table (col1, col2) VALUES (1, 2), (200, 2), (330,3);`,
					"sh2": `INSERT INTO test_table (col1, col2) VALUES (101, 102), (4404, 4);`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			name:  "BatchInsertFollowing",
			query: "INSERT INTO test_table (col1, col2) VALUES (1, 2), (101, 102),  (303, 202) RETURNING *;",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
				{
					Name: "sh1",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `INSERT INTO test_table (col1, col2) VALUES (1, 2), (303, 202) RETURNING *;`,
					"sh2": `INSERT INTO test_table (col1, col2) VALUES (101, 102) RETURNING *;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			values := parseValuesClause(t, tt.query, "")
			result, err := RewriteDistributedRelBatchInsert(tt.query, values, tt.shs)

			if tt.wantErr && err == nil {
				t.Errorf("ModifyQuery/%s expected error, got nil. Plan: %+v", tt.name, result)
				return
			}

			if err != nil {
				if (err != nil) != tt.wantErr {
					t.Errorf("ModifyQuery/%s error = %v, wantErr %v", tt.name, err, tt.wantErr)
				}
				return
			}

			if expected, ok := tt.expected.(*plan.ScatterPlan); ok {
				sort.Slice(expected.ExecTargets, func(i, j int) bool {
					return expected.ExecTargets[i].Name < expected.ExecTargets[j].Name
				})
			}
			sort.Slice(result.ExecTargets, func(i, j int) bool {
				return result.ExecTargets[i].Name < result.ExecTargets[j].Name
			})
			assert.Equal(tt.expected, result)
		})
	}
}

func TestModifyDistributedWithAUXQuery(t *testing.T) {
	assert := assert.New(t)

	type tcase struct {
		query    string
		cteName  string
		ro       bool
		expected plan.Plan
		shs      []kr.ShardKey
		wantErr  bool
	}

	for _, tt := range []tcase{
		{
			query:   `with vals (i) as (VALUES (1), (300)) INSERT INTO t select i from vals;`,
			cteName: "vals",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `with vals (i) as (VALUES (1)) INSERT INTO t select i from vals;`,
					"sh2": `with vals (i) as (VALUES (300)) INSERT INTO t select i from vals;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			query:   `with vals as (VALUES (1), (300)) INSERT INTO t select * from vals;`,
			cteName: "vals",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `with vals as (VALUES (1)) INSERT INTO t select * from vals;`,
					"sh2": `with vals as (VALUES (300)) INSERT INTO t select * from vals;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			query:   `with s as (select * from tt), vals (i) as (VALUES (1), (300)) INSERT INTO t select i from vals;`,
			cteName: "vals",
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				BasePlan: plan.BasePlan{H: planopts.PlanOpts{AutoLinearize: true}},
				SubPlan:  &plan.ModifyTable{},
				OverwriteQuery: map[string]string{
					"sh1": `with s as (select * from tt), vals (i) as (VALUES (1)) INSERT INTO t select i from vals;`,
					"sh2": `with s as (select * from tt), vals (i) as (VALUES (300)) INSERT INTO t select i from vals;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},

		{
			query:   `with vals (i) as (VALUES (1), (300)) select i from vals JOIN t ON t.i = vals.i;`,
			cteName: "vals",
			ro:      true,
			shs: []kr.ShardKey{
				{
					Name: "sh1",
				},
				{
					Name: "sh2",
				},
			},
			expected: &plan.ScatterPlan{
				OverwriteQuery: map[string]string{
					"sh1": `with vals (i) as (VALUES (1)) select i from vals JOIN t ON t.i = vals.i;`,
					"sh2": `with vals (i) as (VALUES (300)) select i from vals JOIN t ON t.i = vals.i;`,
				},
				ExecTargets: []kr.ShardKey{
					{
						Name: "sh1",
					},
					{
						Name: "sh2",
					},
				},
			},
			wantErr: false,
		},
	} {
		t.Run("rewrite", func(t *testing.T) {
			values := parseValuesClause(t, tt.query, tt.cteName)
			result, err := RewriteDistributedRelWithValues(tt.query, values, tt.shs, tt.ro)

			if tt.wantErr && err == nil {
				t.Errorf("ModifyQuery expected error, got nil. Plan: %+v", result)
				return
			}

			if err != nil {
				if (err != nil) != tt.wantErr {
					t.Errorf("ModifyQuery error = %v", err)
				}
				return
			}

			if expected, ok := tt.expected.(*plan.ScatterPlan); ok {
				sort.Slice(expected.ExecTargets, func(i, j int) bool {
					return expected.ExecTargets[i].Name < expected.ExecTargets[j].Name
				})
			}
			sort.Slice(result.ExecTargets, func(i, j int) bool {
				return result.ExecTargets[i].Name < result.ExecTargets[j].Name
			})
			assert.Equal(tt.expected, result)
		})
	}
}

func TestCommonValuesRewriteLocations(t *testing.T) {
	for _, tt := range []struct {
		name    string
		query   string
		cteName string
		ro      bool
		queries map[string]string
	}{
		{
			name:  "keyword in comment and identifiers",
			query: `/* VALUES (99) */ INSERT INTO "ı_values" ("values") VALUES (1), (2) RETURNING "values";`,
			queries: map[string]string{
				"sh1": `/* VALUES (99) */ INSERT INTO "ı_values" ("values") VALUES (1) RETURNING "values";`,
				"sh2": `/* VALUES (99) */ INSERT INTO "ı_values" ("values") VALUES (2) RETURNING "values";`,
			},
		},
		{
			name:  "identifier containing keyword",
			query: `INSERT INTO values_log VALUES (1), (2);`,
			queries: map[string]string{
				"sh1": `INSERT INTO values_log VALUES (1);`,
				"sh2": `INSERT INTO values_log VALUES (2);`,
			},
		},
		{
			name:    "second VALUES CTE",
			query:   `WITH other(i) AS (VALUES (99)), vals(i) AS (VALUES (1), (2)) INSERT INTO t SELECT i FROM vals;`,
			cteName: "vals",
			queries: map[string]string{
				"sh1": `WITH other(i) AS (VALUES (99)), vals(i) AS (VALUES (1)) INSERT INTO t SELECT i FROM vals;`,
				"sh2": `WITH other(i) AS (VALUES (99)), vals(i) AS (VALUES (2)) INSERT INTO t SELECT i FROM vals;`,
			},
		},
		{
			name:    "quoted CTE after string literal",
			query:   `WITH other AS (SELECT 'VALUES (99)'), "Values CTE"(i) AS (values (1), (2)) SELECT * FROM "Values CTE";`,
			cteName: "Values CTE",
			ro:      true,
			queries: map[string]string{
				"sh1": `WITH other AS (SELECT 'VALUES (99)'), "Values CTE"(i) AS (values (1)) SELECT * FROM "Values CTE";`,
				"sh2": `WITH other AS (SELECT 'VALUES (99)'), "Values CTE"(i) AS (values (2)) SELECT * FROM "Values CTE";`,
			},
		},
		{
			name:  "VALUES at offset zero",
			query: `VALUES (1), (2);`,
			ro:    true,
			queries: map[string]string{
				"sh1": `VALUES (1);`,
				"sh2": `VALUES (2);`,
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			values := parseValuesClause(t, tt.query, tt.cteName)
			p, err := CommonValuesRewrite(tt.query, values, []kr.ShardKey{{Name: "sh1"}, {Name: "sh2"}}, tt.ro)
			require.NoError(t, err)
			assert.Equal(t, tt.queries, p.OverwriteQuery)
			assert.ElementsMatch(t, []kr.ShardKey{{Name: "sh1"}, {Name: "sh2"}}, p.ExecTargets)
			if tt.ro {
				assert.Nil(t, p.SubPlan)
			} else {
				assert.IsType(t, &plan.ModifyTable{}, p.SubPlan)
			}
		})
	}
}

func TestCommonValuesRewriteInvalidLocation(t *testing.T) {
	query := "INSERT INTO t VALUES (1)"
	for _, loc := range []lyx.ParseLoc{lyx.ParseLocUnknown, 0, len(query), len(query) + 1} {
		t.Run(fmt.Sprint(loc), func(t *testing.T) {
			values := parseValuesClause(t, query, "")
			values.ValuesLoc = loc
			p, err := CommonValuesRewrite(query, values, []kr.ShardKey{{Name: "sh1"}}, false)
			require.Error(t, err)
			assert.Nil(t, p)
		})
	}
}

func BenchmarkModifyQuery(b *testing.B) {
	query := "INSERT INTO table_name (col1, col3) VALUES (1, 3);"
	colname := "col2"
	nextval := "42"

	for b.Loop() {
		_, _ = RewriteReferenceRelationAutoIncInsert(query, colname, func() (string, error) {
			return nextval, nil
		})
	}
}

func buildInsertNTuples(n int) (string, []kr.ShardKey) {
	shards := []string{"sh1", "sh2", "sh3", "sh4"}
	var b strings.Builder
	b.WriteString("INSERT INTO t (id, val) VALUES ")
	shs := make([]kr.ShardKey, n)
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, 'v%d')", i, i)
		shs[i] = kr.ShardKey{Name: shards[i%len(shards)]}
	}
	return b.String(), shs
}

func buildInsertLargeValues(tuples, strLen int) (string, []kr.ShardKey) {
	shards := []string{"sh1", "sh2"}
	val := "'" + strings.Repeat("x", strLen) + "'"
	var b strings.Builder
	b.Grow(tuples * (strLen + 16))
	b.WriteString("INSERT INTO t (id, data) VALUES ")
	shs := make([]kr.ShardKey, tuples)
	for i := 0; i < tuples; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d, %s)", i, val)
		shs[i] = kr.ShardKey{Name: shards[i%len(shards)]}
	}
	return b.String(), shs
}

func buildInsertWithReturning(n int) (string, []kr.ShardKey) {
	q, shs := buildInsertNTuples(n)
	return q + " RETURNING id, val", shs
}

func BenchmarkCommonValuesRewrite(b *testing.B) {
	for _, tt := range []struct {
		name  string
		build func() (string, []kr.ShardKey)
	}{
		{
			name:  "10-tuples/returning",
			build: func() (string, []kr.ShardKey) { return buildInsertWithReturning(10) },
		},
		{
			name:  "large-values/512B/10-tuples",
			build: func() (string, []kr.ShardKey) { return buildInsertLargeValues(10, 512) },
		},
		{
			name:  "large-values/64KB/4-tuples",
			build: func() (string, []kr.ShardKey) { return buildInsertLargeValues(4, 64*1024) },
		},
	} {
		b.Run(tt.name, func(b *testing.B) {
			query, shs := tt.build()
			values := parseValuesClause(b, query, "")
			b.SetBytes(int64(len(query)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				_, _ = CommonValuesRewrite(query, values, shs, false)
			}
		})
	}
}

func buildCTEInsertNTuples(n int) (string, []kr.ShardKey) {
	var b strings.Builder
	b.WriteString("with vals (i) as (VALUES ")
	shs := make([]kr.ShardKey, n)
	shards := []string{"sh1", "sh2", "sh3", "sh4"}
	for i := 0; i < n; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%d)", i)
		shs[i] = kr.ShardKey{Name: shards[i%len(shards)]}
	}
	b.WriteString(") INSERT INTO t SELECT i FROM vals")
	return b.String(), shs
}

func buildCTEInsertLargeValues(tuples, strLen int) (string, []kr.ShardKey) {
	val := "'" + strings.Repeat("x", strLen) + "'"
	var b strings.Builder
	b.Grow(tuples * (strLen + 32))
	b.WriteString("with vals (i) as (VALUES ")
	shs := make([]kr.ShardKey, tuples)
	shards := []string{"sh1", "sh2"}
	for i := 0; i < tuples; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "(%s)", val)
		shs[i] = kr.ShardKey{Name: shards[i%len(shards)]}
	}
	b.WriteString(") INSERT INTO t SELECT i FROM vals")
	return b.String(), shs
}

func BenchmarkRewriteDistributedRelWithValues(b *testing.B) {
	for _, tt := range []struct {
		name  string
		build func() (string, []kr.ShardKey)
	}{
		{
			name:  "10-tuples/4-shards",
			build: func() (string, []kr.ShardKey) { return buildCTEInsertNTuples(10) },
		},
		{
			name:  "large-values/512B/10-tuples",
			build: func() (string, []kr.ShardKey) { return buildCTEInsertLargeValues(10, 512) },
		},
		{
			name:  "large-values/64KB/4-tuples",
			build: func() (string, []kr.ShardKey) { return buildCTEInsertLargeValues(4, 64*1024) },
		},
	} {
		b.Run(tt.name, func(b *testing.B) {
			query, shs := tt.build()
			values := parseValuesClause(b, query, "vals")
			b.SetBytes(int64(len(query)))
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				_, _ = RewriteDistributedRelWithValues(query, values, shs, false)
			}
		})
	}
}

const perfRuns = 5

type rewritePerfCase struct {
	name     string
	tuples   int
	strLen   int
	deadline time.Duration
}

func runner(t *testing.T, tt rewritePerfCase) {
	t.Helper()
	query, shs := buildInsertLargeValues(tt.tuples, tt.strLen)
	values := parseValuesClause(t, query, "")

	// warm up
	if _, err := CommonValuesRewrite(query, values, shs, false); err != nil {
		t.Fatalf("rewrite failed: %v", err)
	}

	var total time.Duration
	for i := 0; i < perfRuns; i++ {
		start := time.Now()
		if _, err := CommonValuesRewrite(query, values, shs, false); err != nil {
			t.Fatalf("rewrite failed: %v", err)
		}
		total += time.Since(start)
	}
	avg := total / perfRuns

	if avg >= tt.deadline {
		t.Fatalf("rewriting %d tuples (strLen=%d): avg over %d runs = %s, want < %s",
			tt.tuples, tt.strLen, perfRuns, avg, tt.deadline)
	}
	t.Logf("rewritten %d tuples (strLen=%d): avg %s over %d runs (limit %s)",
		tt.tuples, tt.strLen, avg, perfRuns, tt.deadline)
}

func TestCommonValuesRewritePerf(t *testing.T) {
	for _, tt := range []rewritePerfCase{
		{name: "1k-str/1k-tuples", tuples: 1000, strLen: 1024, deadline: 50 * time.Millisecond},
		{name: "64k-str/100-tuples", tuples: 100, strLen: 64 * 1024, deadline: 150 * time.Millisecond},
		{name: "64k-str/2k-tuples", tuples: 2000, strLen: 64 * 1024, deadline: 1500 * time.Millisecond},
	} {
		t.Run(tt.name, func(t *testing.T) {
			runner(t, tt)
		})
	}
}
