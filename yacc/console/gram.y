
%{
package spqrparser

import (
	"fmt"
	"time"

	"crypto/rand"
	"encoding/hex"
	"encoding/binary"
	"strings"
	"math"
	"github.com/pg-sharding/lyx/lyx"
	"github.com/pg-sharding/spqr/router/rfqn"
)

const SIGNED_INT_RANGE_ERROR string = "the Signed Value should be at the range of [-9223372036854775808, 9223372036854775807]."

func randomHex(n int) (string, error) {
	bytes := make([]byte, n)
	if _, err := rand.Read(bytes); err != nil {
	  return "", err
	}
	return hex.EncodeToString(bytes), nil
}

%}

// fields inside this union end up as the fields in a structure known
// as ${PREFIX}SymType, of which a reference is passed to the lexer.
%union {
	str                    string
	strlist                []string
	byte                   byte
	bytes                  []byte
	integer                int
	uinteger               uint
	uintegerlist           []uint
	bool                   bool
	empty                  struct{}

    set                    *Set
	statement              Statement
	statementList		   []Statement
	show                   *Show
	help                   *Help

	drop                   *Drop
	create                 *Create
	rename                 *Rename

	kill                   *Kill
	lock                   *Lock
	unlock                 *Unlock


	krbound                *KeyRangeBound

	qname		   		   *rfqn.RelationFQN
	qnameList		   	 []*rfqn.RelationFQN
	ds                     *DistributionDefinition
	kr                     *KeyRangeDefinition
	krForDistr 			   *KeyRangesForDistributionDefinition
	customDistrRange 	   *CustomDistributionRange
	shard                  *ShardDefinition

	register_router        *RegisterRouter
	unregister_router      *UnregisterRouter
	
	split                  *SplitKeyRange
	move                   *MoveKeyRange
	unite                  *UniteKeyRange
	
	redistribute           *RedistributeKeyRange
	rebalance 			   *RebalanceDistribution
	stopRebalance          *StopRebalance

	invalidate             *Invalidate
	sync_reference_tables  *SyncReferenceTables
	alter_reference_table_storage *AlterReferenceTableStorage

	shutdown               *Shutdown
	listen                 *Listen

	trace                  *TraceStmt
	stoptrace              *StopTraceStmt

	distribution           *DistributionDefinition

	alter                  *Alter
	alter_distribution     *AlterDistribution
	distributed_relation   *DistributedRelation
	alter_default_shard    *AlterDefaultShard

	/* ICP */
	icp						*InstanceControlPoint
	icpAction				*ICPointAction
	duration				time.Duration

	grant					*GrantStmt
	privilege_target		*PrivTarget
	
	relations              []*DistributedRelation
	relation               *DistributedRelation
	dEntrieslist 	       []DistributionKeyEntry

	distrKeyEntry          DistributionKeyEntry
	aiEntry                *AutoIncrementEntry

	key_range_selector     *KeyRangeSelector
	distribution_selector  *DistributionSelector
	aiEntrieslist          []*AutoIncrementEntry

    colref                 *lyx.ColumnRef
	colreflist			   []*lyx.ColumnRef
    where                  lyx.Node
	expr				   lyx.Node

	order_clause 		   lyx.Node
	opt_asc_desc		   int

	group_clause		   GroupByClause

	retryMoveTaskGroup     *RetryMoveTaskGroup
	stopMoveTaskGroup      *StopMoveTaskGroup

	typedColRef         	TypedColRef
	routingExpr				[]TypedColRef

	alter_relation          *AlterRelationV2
	alter_shard             *AlterShard
	option				   	GenericOption
	options				   	[]GenericOption

	begin 					*Begin
	commit 					*Commit
	rollback 				*Rollback

	call                    *Call

	drop_selector           DropSelector

	privilege               Privilege
	privilege_list          []Privilege
}

// any non-terminal which returns a value needs a type, which is
// really a field name in the above union struct
//%type <val> expr number

// same for terminals
%token <str> IDENT COMMAND

// DDL
%token <str> HELP SHOW KILL

// SQL
%token <str> WHERE OR AND

%type< where> where_clause
%type<expr> AexprConst a_expr c_expr

// '='
%token<str> TEQ
// ','
%token<str> TCOMMA
// '.'
%token<str> TDOT

/* any const */
%token<str> SCONST

%token<uinteger> ICONST
%token<uinteger> INVALID_ICONST


%type<bytes> key_range_bound_elem

%type<krbound>  key_range_bound

// ';'
%token<str> TSEMICOLON
// '-'
%token<str> TMINUS
// '+'
%token<str> TPLUS
// '*'
%token<str> TMUL

// '<' '>'
%token<str> TLESS TGREATER 


// '(' & ')', '[' & ']'
%token<str> TOPENBR TCLOSEBR TOPENSQBR  TCLOSESQBR

%token<str> NOT

%type<colref> ColRef
%type<colreflist> ColRef_list


%type<integer> opt_show_kind

%type<str> any_val any_id shard_id opt_any_id reserved_keyword

%type<uinteger> any_uint
// CMDS
%type <statement> command

%type <statementList> multiStmt

// routers
%token <str> SHUTDOWN LISTEN REGISTER UNREGISTER ROUTER ROUTE

%token <str> CREATE ADD DROP LOCK UNLOCK SPLIT MOVE SET CASCADE ATTACH ALTER DETACH REDISTRIBUTE REBALANCE REFERENCE CHECK APPLY UNIQUE RENAME CALL
%token <str> COLUMN TABLE TABLES RELATIONS BACKENDS HASH FUNCTION KEY RANGE RANGES USING DISTRIBUTION RELATION REPLICATED AUTO INCREMENT SEQUENCE SCHEMA INDEX STORAGE
%token <str> SHARDS SHARD COLUMNS HOSTS
%token <str> BY FROM TO WITH UNITE ALL ADDRESS FOR BETWEEN
%token <str> CLIENT
%token <str> BATCH SIZE NOWAIT
%token <str> INVALIDATE CACHE
%token <str> SYNC
%token <str> RETRY
%token <str> DISTRIBUTED IN ON
%token <str> DEFAULT
%token <str> STALE CLIENTS
%token <str> OPTIONS FORCE
%token <str> META ONLY
%token <str> BEGIN COMMIT ROLLBACK
%token <str> MIGRATION RESET
%token <str> SELECT

%token <str> IF EXISTS

%token <str> IDENTITY MURMUR CITY 

%token<str> START STOP TRACE MESSAGES IMMEDIATE

%token<str> TASK GROUP

%token<str> SYSTEM RELOAD RESTART REBOOTSTRAP ROTATE

%token<str> SECONDS WAIT PANIC SLEEP ERROR

%token<str> GRANT PRIVILEGES USAGE

%token<str> LOCAL GLOBAL

/* types */
%token<str> VARCHAR INTEGER INT TYPES UUID TYPE

/* ICP */
%token<str> CONTROL POINT

/* any operator multi-character, produced by the lexer */
%token<str> OP


%type<key_range_selector> key_range_stmt key_range_select_stmt
%type<distribution_selector> distribution_select_stmt
%type<statement> create_target
%type<drop_selector> drop_target

%type <str> show_statement_type
%type <str> kill_statement_type

%type <show> show_stmt
%type <help> help_stmt
%type <str> help_command_name help_word
%type <kill> kill_stmt

%type <drop> drop_stmt
%type <create> add_stmt create_stmt
%type <rename> rename_stmt

%type <trace> trace_stmt
%type <stoptrace> stoptrace_stmt

%type<qname> qualified_name sync_reference_name
%type<qnameList> qualified_name_list
%type <ds> distribution_define_stmt
%type <kr> key_range_define_stmt
%type <krForDistr> key_ranges_for_distribution_define_stmt
%type <customDistrRange> opt_custom_distr_range
%type <shard> shard_define_stmt

%type<strlist> grantee_list
%type<str> grantee

%type<privilege> privilege
%type<privilege_list> privileges privilege_list

%type<dEntrieslist> distribution_key_argument_list
%type<aiEntrieslist> opt_auto_increment
%type<aiEntrieslist> auto_inc_argument_list
%type<uinteger> opt_auto_increment_start_clause
%type<distribution_selector> opt_distribution_selector

%type<distrKeyEntry> distribution_key_entry routing_expr
%type<aiEntry> auto_increment_entry

%type<str> opt_hash_function_clause hash_function_clause
%type<str> hash_function_name

%type<alter> alter_stmt create_distributed_relation_stmt
%type<alter_distribution> distribution_alter_stmt
%type<alter_shard> shard_alter_stmt

%type<icp> icp_stmt

%type<invalidate> invalidate_stmt
%type<sync_reference_tables> sync_reference_tables_stmt
%type<alter_reference_table_storage> alter_reference_table_storage_stmt

%type<relations> relation_attach_stmt
%type<relations> distributed_relation_list_def

%type<distributed_relation> distributed_relation_def

%type<strlist> opt_show_columns show_columns_list

%type<alter_relation> relation_alter_stmt_v2

%type<begin> begin_stmt
%type<commit> commit_stmt
%type<rollback> rollback_stmt

%type<strlist> col_types_list opt_col_types any_id_list opt_on_shards
%type<str> col_types_elem
%type<bool> opt_cascade
%type<str> opt_default_shard
%type<options> options opt_options alter_generic_options generic_option_list alter_generic_option_list
%type<option> generic_option_elem alter_generic_option_elem
%type<bool> opt_force
%type<str> opt_shard_name
%type<bool> opt_if_not_exists opt_if_exists

%type<statement> alter_sys_target

%token <str> ASC DESC ORDER
%type <order_clause> order_clause
%type <opt_asc_desc> opt_asc_desc
%type <group_clause> group_clause
%type <unlock> unlock_stmt
%type <lock> lock_stmt
%type <shutdown> shutdown_stmt
%type <listen> listen_stmt
%type <split> split_key_range_stmt
%type <move> move_key_range_stmt
%type <redistribute> redistribute_stmt
%type <rebalance> rebalance_stmt
%type <unite> unite_key_range_stmt
%type <register_router> register_router_stmt
%type <unregister_router> unregister_router_stmt
%type <integer> opt_batch_size
%type <str> opt_redistr_id

%type <typedColRef>  typed_col_ref
%type <routingExpr> routing_expr_column_list

%type <retryMoveTaskGroup> retry_move_task_group
%type <stopMoveTaskGroup> stop_move_task_group
%type <stopRebalance> stop_rebalance_stmt
%type <bool> opt_no_wait opt_immediate opt_check

%type<grant> GrantStmt
%type<privilege_target> privilege_target

%type<icpAction> opt_icp_action 
%type<duration> opt_duration

%type<call> call_stmt

%left		OR
%left		AND
%right		NOT
%nonassoc	TLESS TGREATER TEQ
%left		OP		/* multi-character operator */
%left		TPLUS TMINUS
%left		TMUL 
%left		TOPENSQBR TCLOSESQBR
%left		TOPENBR TCLOSEBR

%start root

%%

root: multiStmt semicolon_opt {
	setParseTree(yylex, $1)
}



multiStmt: 
			command {
				$$ = []Statement{$1}
			} | 
			multiStmt TSEMICOLON command {
				$$ = append($1, $3)
			}
	;


semicolon_opt:
	/*empty*/ {}
	| TSEMICOLON {}


command:
	{
		$$ = nil
	}
	|
	add_stmt
	{
		$$ = $1
	}
	| create_stmt
	{
		$$ = $1
	}
	| trace_stmt
	{
		$$ = $1
	}
	| stoptrace_stmt
	{
		$$ = $1
	}
	| drop_stmt
	{
		$$ = $1
	}
	| lock_stmt
	{
		$$ = $1
	}
	| unlock_stmt
	{
		$$ = $1
	}
	| show_stmt
	{
		$$ = $1
	}
	| help_stmt
	{
		$$ = $1
	}
	| kill_stmt
	{
		$$ = $1
	}
	| listen_stmt
	{
		$$ = $1
	}
	| shutdown_stmt
	{
		$$ = $1
	}
	| split_key_range_stmt
	{
		$$ = $1
	}
	| move_key_range_stmt
	{
		$$ = $1
	}
	| redistribute_stmt
	{
		$$ = $1
	}
	| rebalance_stmt
	{
		$$ = $1
	}
	| unite_key_range_stmt
	{
		$$ = $1
	}
	| register_router_stmt
	{
		$$ = $1
	}
	| unregister_router_stmt
	{
		$$ = $1
	}
	| alter_stmt
	{
		$$ = $1
	}
	| invalidate_stmt
	{
		$$ = $1
	} 
	| retry_move_task_group
	{
		$$ = $1
	}
	| stop_move_task_group
	{
		$$ = $1
	}
	| stop_rebalance_stmt
	{
		$$ = $1
	}
	| sync_reference_tables_stmt
	{
		$$ = $1
	}
	| alter_reference_table_storage_stmt
	{
		$$ = $1
	}
	| create_distributed_relation_stmt
	{
		$$ = $1
	} | icp_stmt
	{
		$$ = $1
	} | GrantStmt
	{
		$$ = $1
	} | rename_stmt 
	{
		$$ = $1
	} | begin_stmt
	{
		$$ = $1
	} | commit_stmt
	{
		$$ = $1
	} | rollback_stmt
	{
		$$ = $1
	} | call_stmt
	{
		$$ = $1
	}

any_uint:
	ICONST {
		$$ = uint($1)
	}

any_val: any_id
	{
		$$ = $1
	} | ICONST {
		if $1 > uint(math.MaxInt64) {
			yylex.Error(SIGNED_INT_RANGE_ERROR)
			return 1
		} else {
			buf := make([]byte, binary.MaxVarintLen64)
			binary.PutVarint(buf, int64($1))
			$$ = string(buf)
		}
	} | TMINUS ICONST {
		if $2 > uint(-math.MinInt64) {
			yylex.Error(SIGNED_INT_RANGE_ERROR)
			return 1
		} else {
			buf := make([]byte, binary.MaxVarintLen64)
			binary.PutVarint(buf, int64(-$2))
			$$ = string(buf)
		}
	}

any_id: IDENT
	{
		$$ = string($1)
	} | SCONST
	{
		$$ = string($1)
	} | reserved_keyword
	{
		$$ = $1
	}

reserved_keyword:
	SHOW
	{
		$$ = $1
	} | KILL
	{
		$$ = $1
	} | HELP
	{
		$$ = $1
	} | WHERE
	{
		$$ = $1
	} | OR
	{
		$$ = $1
	} | AND
	{
		$$ = $1
	} | NOT
	{
		$$ = $1
	} | SHUTDOWN
	{
		$$ = $1
	} | LISTEN
	{
		$$ = $1
	} | REGISTER
	{
		$$ = $1
	} | UNREGISTER
	{
		$$ = $1
	} | ROUTER
	{
		$$ = $1
	} | ROUTE
	{
		$$ = $1
	} | ERROR
	{
		$$ = $1
	} | CREATE
	{
		$$ = $1
	} | ADD
	{
		$$ = $1
	} | DROP
	{
		$$ = $1
	} | LOCK
	{
		$$ = $1
	} | UNLOCK
	{
		$$ = $1
	} | SPLIT
	{
		$$ = $1
	} | MOVE
	{
		$$ = $1
	} | SET
	{
		$$ = $1
	} | CASCADE
	{
		$$ = $1
	} | ATTACH
	{
		$$ = $1
	} | ALTER
	{
		$$ = $1
	} | DETACH
	{
		$$ = $1
	} | REDISTRIBUTE
	{
		$$ = $1
	} | REFERENCE
	{
		$$ = $1
	} | CHECK
	{
		$$ = $1
	} | APPLY
	{
		$$ = $1
	} | UNIQUE
	{
		$$ = $1
	} | RENAME
	{
		$$ = $1
	} | CALL
	{
		$$ = $1
	} | COLUMN
	{
		$$ = $1
	} | TABLE
	{
		$$ = $1
	} | TABLES
	{
		$$ = $1
	} | RELATIONS
	{
		$$ = $1
	} | BACKENDS
	{
		$$ = $1
	} | HASH
	{
		$$ = $1
	} | FUNCTION
	{
		$$ = $1
	} | KEY
	{
		$$ = $1
	} | RANGE
	{
		$$ = $1
	} | RANGES
	{
		$$ = $1
	} | USING
	{
		$$ = $1
	} | DISTRIBUTION
	{
		$$ = $1
	} | RELATION
	{
		$$ = $1
	} | REPLICATED
	{
		$$ = $1
	} | AUTO
	{
		$$ = $1
	} | INCREMENT
	{
		$$ = $1
	} | SEQUENCE
	{
		$$ = $1
	} | SCHEMA
	{
		$$ = $1
	} | INDEX
	{
		$$ = $1
	} | STORAGE
	{
		$$ = $1
	} | SHARDS
	{
		$$ = $1
	} | SHARD
	{
		$$ = $1
	} | COLUMNS
	{
		$$ = $1
	} | HOSTS
	{
		$$ = $1
	} | BY
	{
		$$ = $1
	} | FROM
	{
		$$ = $1
	} | TO
	{
		$$ = $1
	} | WITH
	{
		$$ = $1
	} | UNITE
	{
		$$ = $1
	} | ADDRESS
	{
		$$ = $1
	} | FOR
	{
		$$ = $1
	} | BETWEEN
	{
		$$ = $1
	} | CLIENT
	{
		$$ = $1
	} | BATCH
	{
		$$ = $1
	} | SIZE
	{
		$$ = $1
	} | NOWAIT
	{
		$$ = $1
	} | INVALIDATE
	{
		$$ = $1
	} | CACHE
	{
		$$ = $1
	} | SYNC
	{
		$$ = $1
	} | RETRY
	{
		$$ = $1
	} | DISTRIBUTED
	{
		$$ = $1
	} | IN
	{
		$$ = $1
	} | ON
	{
		$$ = $1
	} | DEFAULT
	{
		$$ = $1
	} | STALE
	{
		$$ = $1
	} | CLIENTS
	{
		$$ = $1
	} | OPTIONS
	{
		$$ = $1
	} | FORCE
	{
		$$ = $1
	} | META
	{
		$$ = $1
	} | ONLY
	{
		$$ = $1
	} | BEGIN
	{
		$$ = $1
	} | COMMIT
	{
		$$ = $1
	} | ROLLBACK
	{
		$$ = $1
	} | MIGRATION
	{
		$$ = $1
	} | RESET
	{
		$$ = $1
	} | IF
	{
		$$ = $1
	} | EXISTS
	{
		$$ = $1
	} | IDENTITY
	{
		$$ = $1
	} | MURMUR
	{
		$$ = $1
	} | CITY
	{
		$$ = $1
	} | START
	{
		$$ = $1
	} | STOP
	{
		$$ = $1
	} | TRACE
	{
		$$ = $1
	} | MESSAGES
	{
		$$ = $1
	} | IMMEDIATE
	{
		$$ = $1
	} | TASK
	{
		$$ = $1
	} | GROUP
	{
		$$ = $1
	} | SYSTEM
	{
		$$ = $1
	} | RELOAD
	{
		$$ = $1
	} | RESTART
	{
		$$ = $1
	} | REBOOTSTRAP
	{
		$$ = $1
	} | ROTATE
	{
		$$ = $1
	} | SECONDS
	{
		$$ = $1
	} | WAIT
	{
		$$ = $1
	} | PANIC
	{
		$$ = $1
	} | SLEEP
	{
		$$ = $1
	} | GRANT
	{
		$$ = $1
	} | LOCAL
	{
		$$ = $1
	} | GLOBAL
	{
		$$ = $1
	} | VARCHAR
	{
		$$ = $1
	} | INTEGER
	{
		$$ = $1
	} | INT
	{
		$$ = $1
	} | TYPES
	{
		$$ = $1
	} | UUID
	{
		$$ = $1
	} | TYPE
	{
		$$ = $1
	} | CONTROL
	{
		$$ = $1
	} | POINT
	{
		$$ = $1
	} | ASC
	{
		$$ = $1
	} | DESC
	{
		$$ = $1
	} | ORDER
	{
		$$ = $1
	} | REBALANCE
	{
		$$ = $1
	}

opt_any_id:
	any_id
	{
		$$ = $1
	} | /* EMPTY */ { $$ = ""; }


shard_id: IDENT
	{
		$$ = string($1)
	} | SCONST
	{
		$$ = string($1)
	}

/*****************************************************************************
 *
 *	Names and constants
 *
 *****************************************************************************/

qualified_name_list:
			qualified_name							{ $$ = []*rfqn.RelationFQN{$1}; }
			| qualified_name_list TCOMMA qualified_name { $$ = append($1, $3); }
		;


qualified_name:
	IDENT
	{
		$$ = &rfqn.RelationFQN{RelationName: $1}
	} |
	SCONST
	{
		$$ = &rfqn.RelationFQN{RelationName: $1}
	} |
	IDENT TDOT IDENT
	{
		$$ = &rfqn.RelationFQN{RelationName: $3, SchemaName: $1}
	}



ColRef:
    any_id {
        $$ = &lyx.ColumnRef{
            ColName: $1,
        }
    }

ColRef_list: 
    ColRef_list TCOMMA ColRef
    {
      $$ = append($1, $3)
    } | ColRef {
      $$ = []*lyx.ColumnRef {
		  $1,
	  }
    } 


/*
 * Constants
 */
AexprConst: 
	SCONST {
		$$ = &lyx.AExprSConst{
			Value: $1,
		}
	} |
	ICONST {
		/*
		 * Integer literals are intentionally represented as string constants.
		 */
		$$ = &lyx.AExprSConst{
			Value: fmt.Sprintf("%d", $1),
		}
	}

/*
 * Productions that can be used in both a_expr and b_expr.
 *
 * Note: productions that refer recursively to a_expr or b_expr mostly
 * cannot appear here.	However, it's OK to refer to a_exprs that occur
 * inside parentheses, such as function arguments; that cannot introduce
 * ambiguity to the b_expr syntax.
 */
c_expr:	
			AexprConst
				{ $$ = $1; }
            | TOPENBR a_expr TCLOSEBR {
                $$ = $2
			}

a_expr:		
            c_expr									{ $$ = $1; }
			|
			IDENT {
				/* column ref */
				$$ = &lyx.ColumnRef{
					TableAlias: "",
					ColName: $1,
				}
			}

		/*
		 * These operators must be called out explicitly in order to make use
		 * of bison's automatic operator-precedence handling.  All other
		 * operator names are handled by the generic productions using "Op",
		 * below; and all those operators will have the same precedence.
		 *
		 * If you add more explicitly-known operators, be sure to add them
		 * also to b_expr and to the MathOp list below.
		 */
            |
			 TPLUS a_expr					%prec TMINUS
				{ $$ = $2 }
			| TMINUS a_expr					%prec TMINUS
					{ $$ = $2 }
			| a_expr TPLUS a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| a_expr TMINUS a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| a_expr TMUL a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			
			| a_expr TLESS a_expr
					{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| a_expr TGREATER a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| a_expr TEQ a_expr					%prec OP
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			// | a_expr TNOT_EQUALS a_expr
			// 	{
            //          $$ = &lyx.AExprOp{
            //             Left: $1,
            //             Right: $3,
            //             Op: $2,
            //         } 
            //     }
			| a_expr OP a_expr				%prec OP
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }

			| a_expr AND a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| a_expr OR a_expr
				{
                     $$ = &lyx.AExprOp{
                        Left: $1,
                        Right: $3,
                        Op: $2,
                    } 
                }
			| NOT a_expr
				{
                     $$ = &lyx.AExprNot{Arg:$2}
                }


where_clause:
    /* empty */
    {
        $$ = &lyx.AExprEmpty{}
    }
    | WHERE a_expr
    {
        $$ = $2
    }


show_statement_type:
	IDENT
	{
		switch v := strings.ToLower(string($1)); v {
		case DatabasesStr, RoutersStr, PoolsStr, 
			InstanceStr, ShardsStr, BackendConnectionsStr, 
			KeyRangesStr, KeyRangesExtendedStr, StatusStr,
			DistributionsStr, CoordinatorAddrStr, VersionStr,
			ReferenceRelationsStr, TaskGroupStr, TaskGroupsStr,
			PreparedStatementsStr, QuantilesStr, SequencesStr,
			IsReadOnlyStr, TransactionReadOnlyStr, MoveStatsStr, TsaCacheStr, Users,
			MoveTaskStr, MoveTasksStr, UniqueIndexesStr,
			TaskGroupExtendedStr, TaskGroupsExtendedStr, RedistributeTasksStr,
			ErrorStr, StartupFinishedStr, TwoPhaseTXStr, TwoPhaseTXExtStr,
			TwoPhaseTXStorageStr, FileSettingsStr, TaskGroupWorkersStr,
			ShardsExtendedStr, MeanKRLockTimeStr, HostsExtendedStr, MigrationsStr:
			$$ = v
		default:
			$$ = UnsupportedStr
		}
	} | RELATIONS {
		$$ = $1
	} | HOSTS {
		$$ = $1
	} | SHARDS {
		$$ = $1
	} | CLIENTS {
		$$ = $1
	}

kill_statement_type:
	CLIENT 
	{
		$$ = string($1)
	} | TASK
	{

		$$ = string("task")
	}
	| IDENT
	{
		switch v := string($1); v {
		case BackendStr:
			$$ = v
		default:
			$$ = UnsupportedStr
		}
	}

opt_cascade:
	CASCADE { $$ = true } | {$$ = false}

opt_if_not_exists:
	IF NOT EXISTS { $$ = true } | /* EMPTY */ { $$ = false }

opt_if_exists:
	IF EXISTS { $$ = true } | /* EMPTY */ { $$ = false }

drop_stmt:
	DROP drop_target opt_if_exists any_id opt_cascade
	{
		el := $2
		el.SetID($4)
		$$ = &Drop{Element: el, IfExists: $3, CascadeDelete: $5}
	} |
	DROP drop_target opt_if_exists ALL opt_cascade
	{
		el := $2
		el.SetID("*")
		$$ = &Drop{Element: el, IfExists: $3, CascadeDelete: $5}
	}

drop_target:
	KEY RANGE
	{ $$ = &KeyRangeSelector{} }
	| SHARD
	{ $$ = &ShardSelector{} }
	| TASK GROUP 
	{ $$ = &TaskGroupSelector{} }
	| SEQUENCE
	{ $$ = &SequenceSelector{} }
	| REFERENCE table_or_relation
	{ $$ = &ReferenceRelationSelector{} }
	| UNIQUE INDEX
	{ $$ = &UniqueIndexSelector{} }
	| MOVE TASK 
	{ $$ = &MoveTaskSelector{} }
	| DISTRIBUTION
	{ $$ = &DistributionSelector{} }
	| REDISTRIBUTE TASK
	{ $$ = &RedistributeTaskSelector{} }


/*
 * General-use selectors (do not accept ALL)
 */
key_range_select_stmt:
	KEY RANGE any_id
	{
		$$ = &KeyRangeSelector{KeyRangeID: $3}
	}
	
distribution_select_stmt:
	DISTRIBUTION any_id
	{
		$$ = &DistributionSelector{ID: $2}
	}

add_stmt:
	// Deprecated: ADD is no longer supported, use CREATE instead
	ADD distribution_define_stmt
	{
		yylex.Error("ADD DISTRIBUTION is deprecated, use CREATE DISTRIBUTION instead")
		return 1
	}
	|
	ADD key_range_define_stmt
	{
		yylex.Error("ADD KEY RANGE is deprecated, use CREATE KEY RANGE instead")
		return 1
	} |
	ADD shard_define_stmt
	{
		yylex.Error("ADD SHARD is deprecated, use CREATE SHARD instead")
		return 1
	}

trace_stmt:
	START TRACE ALL MESSAGES
	{
		$$ = &TraceStmt{All: true}
	} | 
	START TRACE CLIENT any_uint {
		$$ = &TraceStmt {
			Client: $4,
		}
	}

stoptrace_stmt:
	STOP TRACE MESSAGES
	{
		$$ = &StopTraceStmt{}
	}


alter_sys_target:
	SYSTEM RELOAD {
		$$ = &System{
			Reload: true,
		}
	} | SYSTEM RESTART {
		$$ = &System{
			Restart: true,
		}
	}  | SYSTEM REBOOTSTRAP {
		$$ = &System{
			Rebootstrap: true,
		}
	} | SYSTEM ROTATE {
		$$ = &System{
			RotateLog: true,
		}
	} | SYSTEM SET any_id TEQ any_val {
		$$ = &System{
			SetGUC: $3,
			SetValue: $5,
		}
	} | SYSTEM SET any_id TO any_val {
		$$ = &System{
			SetGUC: $3,
			SetValue: $5,
		}
	} | SYSTEM MIGRATION SET any_id TEQ any_id {
		$$ = &AlterSystemMigration{Name: $4, Value: $6}
	} | SYSTEM MIGRATION SET any_id TO any_id {
		$$ = &AlterSystemMigration{Name: $4, Value: $6}
	} | SYSTEM MIGRATION RESET any_id {
		$$ = &AlterSystemMigration{Name: $4, Reset: true}
	}

/*****************************************************************************
 *
 * GRANT and REVOKE statements
 *
 *****************************************************************************/

/* XXX: do we need opt_grant_grant_option or opt_granted_by?  */
GrantStmt:	GRANT privileges ON privilege_target TO grantee_list
			 
				{
					n := &GrantStmt{};

					n.IsGrant = true;
					n.Privileges = $2;
					n.Objtype = ($4).Objtype;
					n.Objects = ($4).Objs;
					n.Grantees = $6;
					// n->grant_option = $7;
					// n->grantor = $8;
					$$ = n;
				}
		;



/* Don't bother trying to fold the first two rules into one using
 * opt_table.  You're going to get conflicts.
 */
privilege_target:
			TABLE qualified_name_list
				{
					n := &PrivTarget{};
					n.Objtype = "table";
					n.Objs = $2;
					$$ = n;
				}
			| RELATION qualified_name_list
				{
					n := &PrivTarget{};
					n.Objtype = "table";
					n.Objs = $2;
					$$ = n;
				}
			| SEQUENCE qualified_name_list
				{
					n := &PrivTarget{};
					n.Objtype = "sequence";
					n.Objs = $2;
					$$ = n;
				}
			| DISTRIBUTION qualified_name_list
				{
					n := &PrivTarget{};
					n.Objtype = "distribution";
					n.Objs = $2;
					$$ = n;
				}


/*
 * Privilege names are represented as strings; the validity of the privilege
 * names gets checked at execution.  This is a bit annoying but we have little
 * choice because of the syntactic conflict with lists of role names in
 * GRANT/REVOKE.  What's more, we have to call out in the "privilege"
 * production any reserved keywords that need to be usable as privilege names.
 */

/* either ALL [PRIVILEGES] or a list of individual privileges */
privileges: privilege_list
				{ $$ = $1; }
			| ALL
				{ $$ = nil; }
			| ALL PRIVILEGES
				{ $$ = nil; }

		;

privilege_list:	privilege							{ $$ = []Privilege{$1}; }
			| privilege_list TCOMMA privilege   	{ $$ = append($1, $3); }
		;

privilege:
		CREATE
		{
			$$ = Privilege("create")
		} | ALTER SYSTEM
		{
			$$ = Privilege("alter system");
		} | USAGE
		{
			$$ = Privilege("usage");
		}
		;


grantee_list:
			grantee									{ $$ = []string{$1}; }
			| grantee_list TCOMMA grantee			{ $$ = append($1, $3); }
		;

grantee:
			any_id								{ $$ = $1; }
			// | GROUP_P RoleSpec						{ $$ = $2; }
		;


alter_stmt:
	ALTER distribution_alter_stmt
	{
		$$ = &Alter{Element: $2}
	} | 
	ALTER alter_sys_target
	{
		$$ = &Alter{Element: $2}
	}
	|
	ALTER shard_alter_stmt
	{
		$$ = &Alter{Element: $2}
	}

shard_alter_stmt:
	SHARD any_id alter_generic_options
	{
		$$ = &AlterShard{
			Shard: &ShardSelector{ID: $2},
			Element: &AlterShardOptions{
				Options: $3,
			},
		}
	}

options:
	OPTIONS TOPENBR generic_option_list TCLOSEBR { $$ = $3; }

opt_options:
	options
	{
		$$ = $1
	}
	| /* EMPTY */ { $$ = nil; }

generic_option_list:
	generic_option_elem
		{
			$$ = []GenericOption{$1};
		}
	| generic_option_list TCOMMA generic_option_elem
		{
			$$ = append($1, $3);
		}

generic_option_elem:
	IDENT any_val
		{
			$$ = GenericOption{Name: strings.ToLower($1), Arg: string($2)};
		}

alter_generic_options:
	OPTIONS	TOPENBR alter_generic_option_list TCLOSEBR		{ $$ = $3; }

alter_generic_option_list:
	alter_generic_option_elem
	{
		$$ = []GenericOption{$1};
	}
	| alter_generic_option_list TCOMMA alter_generic_option_elem
	{
		$$ = append($1, $3);
	}

alter_generic_option_elem:
	generic_option_elem
	{
		$$ = $1;
	}
	| SET generic_option_elem
	{
		$$ = $2;
		$$.Action = OptionActionSet;
	}
	| ADD generic_option_elem
	{
		$$ = $2;
		$$.Action = OptionActionAdd;
	}
	| DROP IDENT opt_any_id
	{
		$$ = GenericOption{Name: strings.ToLower($2), Arg: $3}
		$$.Action = OptionActionDrop;
	}

distribution_alter_stmt:
	distribution_select_stmt relation_attach_stmt
	{
		$$ = &AlterDistribution{
			Distribution: $1,
			Element: &AttachRelation{
				Relations:     $2,
			},
		}
	} |
	distribution_select_stmt DETACH table_or_relation opt_if_exists qualified_name
	{
		$$ = &AlterDistribution{
			Distribution: $1,
			Element: &DetachRelation{
				RelationName: $5,
				IfExists: $4,
			},
		}
	} |
	distribution_select_stmt relation_alter_stmt_v2
	{
		$$ = &AlterDistribution{
			Distribution: $1,
			Element: $2,
		}
	} |
	distribution_select_stmt ADD DEFAULT SHARD any_id
	{
		$$ = &AlterDistribution{
			Distribution: $1,
			Element: &AlterDefaultShard{
				Shard: $5,
			},
		}
	} |
	distribution_select_stmt DROP DEFAULT SHARD
	{
		$$ = &AlterDistribution{
			Distribution: $1,
			Element: &DropDefaultShard{},
		}
	}


distribution_key_argument_list: 
    distribution_key_argument_list TCOMMA distribution_key_entry
    {
      $$ = append($1, $3)
    } | distribution_key_entry {
      $$ = []DistributionKeyEntry {
		  $1,
	  }
    } 

typed_col_ref:
	any_id col_types_elem {
		$$ = TypedColRef{
			Column: $1,
			Type: $2,
		}
	}


routing_expr_column_list:
	typed_col_ref {
		$$ = []TypedColRef{ $1 }
	} | routing_expr_column_list TCOMMA typed_col_ref {
		$$ = append($1, $3)
	}

routing_expr:
	hash_function_name TOPENSQBR routing_expr_column_list TCLOSESQBR {
		$$ = DistributionKeyEntry{
			HashFunction: $1,
			Expr: $3,
		}
	}

distribution_key_entry:
	any_id opt_hash_function_clause
	{
		$$ = DistributionKeyEntry {
			Column: $1,
			HashFunction: $2,
		}
	} | routing_expr {
		$$ = $1
	}

opt_distribution:
	DISTRIBUTION
	| /* EMPTY */

distributed_relation_def:
	table_or_relation opt_if_not_exists qualified_name opt_distribution KEY distribution_key_argument_list opt_auto_increment
	{
		$$ = &DistributedRelation{
			Relation:    	 $3,
			DistributionKey: $6,
			AutoIncrementEntries: $7,
			IfNotExists: $2,
		}
	}
	| table_or_relation opt_if_not_exists qualified_name TOPENBR distribution_key_argument_list opt_auto_increment TCLOSEBR
	{
		$$ = &DistributedRelation{
			Relation:    	 $3,
			DistributionKey: $5,
			AutoIncrementEntries: $6,
			IfNotExists: $2,
		}
	}

opt_auto_increment:
    AUTO INCREMENT auto_inc_argument_list {
        $$ = $3
    } | /* EMPTY */ {
        $$ = nil
    }

auto_inc_argument_list: 
    auto_inc_argument_list TCOMMA auto_increment_entry
    {
      $$ = append($1, $3)
    } | auto_increment_entry {
      $$ = []*AutoIncrementEntry {
		  $1,
	  }
    } 

auto_increment_entry:
	any_id opt_auto_increment_start_clause
	{
		$$ = &AutoIncrementEntry {
			Column: $1,
			Start: uint64($2),
		}
	}

opt_auto_increment_start_clause:
	START any_uint
	{
		$$ = $2
	} | /* EMPTY */ {
		$$ = 0
	}


distributed_relation_list_def:
	distributed_relation_def {
		$$ = []*DistributedRelation{$1}
	} | distributed_relation_list_def distributed_relation_def {
		$$  = append($1, $2)
	}

relation_attach_stmt:
	ATTACH distributed_relation_list_def {
		$$ = $2
	}

relation_alter_stmt_v2:
	ALTER table_or_relation qualified_name DISTRIBUTION KEY distribution_key_argument_list {
		$$ = &AlterRelationV2{
			RelationName: $3,
			Element: &AlterRelationDistributionKey{
				DistributionKey: $6,
			},
		}
	} |
	ALTER table_or_relation qualified_name SCHEMA any_id {
		$$ = &AlterRelationV2{
			RelationName: $3,
			Element: &AlterRelationSchema {
				SchemaName: $5,
			},
		}
	} |
	ALTER table_or_relation qualified_name RENAME DISTRIBUTION COLUMN any_id TO any_id {
		$$ = &AlterRelationV2{
			RelationName: $3,
			Element: &RenameDistributionColumn{
				OldName: $7,
				NewName: $9,
			},
		}
	}

opt_distributed:
	DISTRIBUTED | {} /* nothing */

table_or_relation:
	TABLE {} | RELATION {}

tables_or_relations:
	TABLES {} | RELATIONS {}


opt_on_shards:
	ON any_id_list { $$ = $2 } | 
	ON SHARDS any_id_list { $$ = $3 } | /* nothing */ {}

create_stmt:
	CREATE create_target
	{
		$$ = &Create{Element: $2}
	}

create_target:
	distribution_define_stmt
	{ $$ = $1 }
	| key_range_define_stmt
	{ $$ = $1 }
	| key_ranges_for_distribution_define_stmt
	{ $$ = $1 }
	| shard_define_stmt
	{ $$ = $1 }
	| REFERENCE table_or_relation opt_if_not_exists qualified_name opt_auto_increment opt_on_shards
	{
		$$ = &ReferenceRelationDefinition{
				TableName: $4,
                AutoIncrementEntries: $5,
				ShardIDs: $6,
				IfNotExists: $3,
			}
	}
	| UNIQUE INDEX any_id ON qualified_name COLUMNS TOPENBR routing_expr_column_list TCLOSEBR
	{
		$$ = &UniqueIndexDefinition{
			ID:        $3,
			TableName: $5,
			Columns:   $8,
		}
	}

opt_distribution_selector:
	FOR DISTRIBUTION any_id {
		$$ = &DistributionSelector{ID: $3}
	} |
	IN any_id {
		$$ = &DistributionSelector{ID: $2}
	} |  /* empty means default */ {
		$$ = &DistributionSelector{ID: "default"}
	}

create_distributed_relation_stmt:
	CREATE opt_distributed distributed_relation_def opt_distribution_selector
	{
		$$ = &Alter{
			Element: &AlterDistribution{
				Distribution: 	$4,
				Element: &AttachRelation{
					Relations:      []*DistributedRelation{$3},
				},
			},
		}
	}


opt_asc_desc: ASC							{ $$ = lyx.SORTBY_ASC }
			| DESC							{ $$ = lyx.SORTBY_DESC }
			| /*EMPTY*/						{ $$ = lyx.SORTBY_DEFAULT }

order_clause:
    ORDER BY ColRef opt_asc_desc 
	{
		$$ = &lyx.SortBy{
			Node: $3,
			SortbyDir: int64($4),
		}
	} 
	| /* empty */    {$$ = nil}


group_clause:
	GROUP BY ColRef_list
	{
		$$ = GroupBy{Col: $3}
	}
	| /* empty */	 {$$ = GroupByClauseEmpty{}}


show_columns_list:
	any_id { $$ = []string{$1}} | show_columns_list TCOMMA any_id { $$ = append($1, $3)}

opt_show_columns:
	/* Empty */ { $$ = nil } | 
	TOPENBR show_columns_list TCLOSEBR {$$ = $2}

opt_show_kind:
	/* Empty */ { $$ = SHOW_KIND_UNSPEC } | 
	LOCAL { $$ = SHOW_KIND_LOCAL } | 
	GLOBAL {$$ = SHOW_KIND_GLOBAL}

show_stmt:
	SHOW opt_show_kind show_statement_type opt_show_columns where_clause group_clause order_clause
	{
		$$ = &Show{Kind: $2, Cmd: $3, Columns: $4, Where: $5, GroupBy: $6, Order: $7}
	}
	| SELECT TMUL FROM opt_show_kind show_statement_type opt_show_columns where_clause group_clause order_clause
	{
		$$ = &Show{Kind: $4, Cmd: $5, Columns: $6, Where: $7, GroupBy: $8, Order: $9}
	}

help_stmt:
	HELP
	{
		$$ = &Help{CommandName: ""}
	}
	| HELP help_command_name
	{
		$$ = &Help{CommandName: $2}
	}

// help_command_name accepts any sequence of keywords/identifiers
// to allow flexible command lookup like "HELP CREATE DISTRIBUTION"
help_command_name:
	help_word
	{
		$$ = $1
	}
	| help_command_name help_word
	{
		$$ = $1 + " " + $2
	}

// help_word matches keywords and identifiers that can appear in command names
help_word:
	IDENT { $$ = $1 }
	| SYSTEM { $$ = "SYSTEM" }
	| MIGRATION { $$ = "MIGRATION" }
	| SET { $$ = "SET" }
	| RESET { $$ = "RESET" }
	| CREATE { $$ = "CREATE" }
	| DROP { $$ = "DROP" }
	| ALTER { $$ = "ALTER" }
	| SHOW { $$ = "SHOW" }
	| KEY { $$ = "KEY" }
	| RANGE { $$ = "RANGE" }
	| DISTRIBUTION { $$ = "DISTRIBUTION" }
	| SHARD { $$ = "SHARD" }
	| SHARDS { $$ = "SHARDS" }
	| LOCK { $$ = "LOCK" }
	| UNLOCK { $$ = "UNLOCK" }
	| SPLIT { $$ = "SPLIT" }
	| UNITE { $$ = "UNITE" }
	| MOVE { $$ = "MOVE" }
	| REDISTRIBUTE { $$ = "REDISTRIBUTE" }
	| ROUTER { $$ = "ROUTER" }
	| REGISTER { $$ = "REGISTER" }
	| UNREGISTER { $$ = "UNREGISTER" }
	| TABLE { $$ = "TABLE" }
	| TABLES { $$ = "TABLES" }
	| RELATION { $$ = "RELATION" }
	| RELATIONS { $$ = "RELATIONS" }
	| REFERENCE { $$ = "REFERENCE" }
	| ATTACH { $$ = "ATTACH" }
	| DETACH { $$ = "DETACH" }
	| SEQUENCE { $$ = "SEQUENCE" }
	| CLIENT { $$ = "CLIENT" }
	| CLIENTS { $$ = "CLIENTS" }
	| CACHE { $$ = "CACHE" }
	| INVALIDATE { $$ = "INVALIDATE" }
	| SYNC { $$ = "SYNC" }
	| TASK { $$ = "TASK" }
	| GROUP { $$ = "GROUP" }
	| INDEX { $$ = "INDEX" }
	| UNIQUE { $$ = "UNIQUE" }
	| DEFAULT { $$ = "DEFAULT" }
	| ALL { $$ = "ALL" }
	| KILL { $$ = "KILL" }
	| STORAGE { $$ = "STORAGE" }
	| STALE { $$ = "STALE" }
	| BACKENDS { $$ = "BACKENDS" }
	| SCHEMA { $$ = "SCHEMA" }
	| REBALANCE { $$ = "REBALANCE" }
	| STOP { $$ = "STOP" }

lock_stmt:
	LOCK key_range_select_stmt
	{
		$$ = &Lock{KeyRangeID: $2.KeyRangeID}
	}
	// or lock something else


distribution_define_stmt:
	DISTRIBUTION opt_if_not_exists any_id opt_col_types opt_default_shard
	{
		$$ = &DistributionDefinition{
			ID: $3,
			ColTypes: $4,
			DefaultShard: $5,
			IfNotExists: $2,
		}
	}

opt_col_types:
	COLUMN TYPES col_types_list {
		$$ = $3
	} | TOPENBR col_types_list TCLOSEBR {
		/* modern variant */
		$$ = $2
	} | { 
		/* empty column types should be prohibited */
		$$ = nil 
	}

col_types_list:
	col_types_list TCOMMA col_types_elem {
		$$ = append($1, $3)
	} | col_types_elem {
		$$ = []string {
			$1,
		}
	}

col_types_elem:
	VARCHAR {
		$$ = ColumnTypeVarchar
	} | VARCHAR HASH {
		$$ = ColumnTypeVarcharHashed
	} | INTEGER {
		$$ = ColumnTypeInteger
	} | INT {
		$$ = ColumnTypeInteger
	} | INTEGER HASH {
		$$ = ColumnTypeUinteger
	} | INT HASH {
		$$ = ColumnTypeUinteger
	} | UUID {
		$$ = ColumnTypeUUID
	} | UUID HASH {
		$$ = ColumnTypeUUIDHashed
	}

opt_default_shard:
	DEFAULT SHARD any_id {
		$$ = $3
	} | /* EMPTY */ {
		$$ = ""
	}

hash_function_name:
	IDENTITY {
		$$ = "identity"
	} | MURMUR {
		$$ = "murmur"
	} | CITY {
		$$ = "city"
	}

opt_function:
	FUNCTION {} | {}

hash_function_clause:
	HASH opt_function hash_function_name
	{
		$$ = $3
	}

opt_hash_function_clause:
	hash_function_clause {
		$$ = $1
	} | /* EMPTY */ {
		$$ = ""
	}

key_range_bound_elem:
	SCONST
	{
		$$ = []byte($1)
	} | 
	IDENT
	{
		$$ = []byte($1)
	} | ICONST {
		if $1 > uint(math.MaxInt64) {
			yylex.Error(SIGNED_INT_RANGE_ERROR)
			return 1
		} else {
			buf := make([]byte, binary.MaxVarintLen64)
			binary.PutVarint(buf, int64($1))
			$$ = buf
		}
	} | TMINUS ICONST {
		if $2 > uint(-math.MinInt64) {
			yylex.Error(SIGNED_INT_RANGE_ERROR)
			return 1
		} else {
			buf := make([]byte, binary.MaxVarintLen64)
			binary.PutVarint(buf, int64(-$2))
			$$ = buf
		}
	}

key_range_bound:
	key_range_bound_elem { 
		$$ = &KeyRangeBound{
			Pivots: [][]byte{
				$1,
			},
		}
	} 
	| key_range_bound TCOMMA key_range_bound_elem {
		$$ = &KeyRangeBound{
			Pivots: append($1.Pivots, $3),
		}
	}


key_range_define_stmt:
	KEY RANGE opt_if_not_exists any_id FROM key_range_bound ROUTE TO shard_id opt_distribution_selector
	{
		$$ = &KeyRangeDefinition{
			KeyRangeID: $4,
			LowerBound: $6,
			ShardID: $9,
			Distribution: $10,
			IfNotExists: $3,
		}
	}
	| KEY RANGE FROM key_range_bound ROUTE TO any_id opt_distribution_selector
	{
		str, err := randomHex(6)
		if err != nil {
			panic(err)
		}
		$$ = &KeyRangeDefinition{
			LowerBound: $4,
			ShardID: $7,
			Distribution: $8,
			KeyRangeID: "kr"+str,
		}
	}

key_ranges_for_distribution_define_stmt:
	KEY RANGES FOR DISTRIBUTION any_id opt_custom_distr_range USING SHARDS any_id_list
	{
		$$ = &KeyRangesForDistributionDefinition{
			Distribution: &DistributionSelector{
				ID: $5,
			},
			Shards: $9,
			DataKeyRange: $6,
		}
	}
	| KEY RANGES FOR DISTRIBUTION any_id opt_custom_distr_range USING ALL SHARDS
	{
		$$ = &KeyRangesForDistributionDefinition{
			Distribution: &DistributionSelector{
				ID: $5,
			},
			Shards: []string{"*"},
			DataKeyRange: $6,
		}
	}
	| KEY RANGES FOR DISTRIBUTION any_id opt_custom_distr_range
	{
		$$ = &KeyRangesForDistributionDefinition{
			Distribution: &DistributionSelector{
				ID: $5,
			},
			Shards: []string{"*"},
			DataKeyRange: $6,
		}
	}

opt_custom_distr_range:
	BETWEEN key_range_bound AND key_range_bound
	{
		$$ = &CustomDistributionRange{
			LowerBound: $2,
			UpperBound: $4,
		}
	}
	| /* nothing */ { $$ = nil }

shard_define_stmt:
	SHARD opt_shard_name opt_options opt_force
	{
		$$ = &ShardDefinition{
			Id: $2,
			Options: $3,
			Force: $4,
		}
	}
	|
	SHARD opt_shard_name opt_options CHECK
	{
		$$ = &ShardDefinition{
			Id: $2,
			Options: $3,
			Force: false,
			DryRun: true,
		}
	}

opt_force:
	FORCE { $$ = true } | {$$ = false}

opt_shard_name:
	IDENT { $$ = string($1) }
	| SCONST { $$ = string($1) }
	|
	{
		str, err := randomHex(6)
		if err != nil {
			panic(err)
		}
		$$ = "shard" + str
	}

any_id_list:
	any_val
	{
		$$ = []string{$1}
	}
	|
	any_id_list TCOMMA any_val
	{
		$$ = append($1, $3)
	} 

unlock_stmt:
	/* We accept ALL here */
	UNLOCK key_range_stmt
	{
		$$ = &Unlock{KeyRangeID: $2.KeyRangeID}
	}

key_range_stmt:
	KEY RANGE any_id
	{
		$$ = &KeyRangeSelector{KeyRangeID: $3}
	}
	| KEY RANGE ALL
	{
		$$ = &KeyRangeSelector{KeyRangeID: `*`}
	}

split_key_range_stmt:
	SPLIT key_range_select_stmt FROM any_id BY key_range_bound
	{
		$$ = &SplitKeyRange{KeyRangeID: $2.KeyRangeID, KeyRangeFromID: $4, Border: $6}
	}

kill_stmt:
	KILL kill_statement_type any_uint
	{
		$$ = &Kill{Cmd: $2, Target: $3}
	} |	KILL kill_statement_type IDENT
	{
		$$ = &Kill{Cmd: $2, TargetID: $3}
	} |	KILL kill_statement_type SCONST
	{
		$$ = &Kill{Cmd: $2, TargetID: $3}
	}


move_key_range_stmt:
	MOVE key_range_select_stmt TO any_id
	{
		$$ = &MoveKeyRange{KeyRangeID: $2.KeyRangeID, DestShardID: $4}
	} | MOVE key_range_select_stmt TO any_id META ONLY
	{
		$$ = &MoveKeyRange{KeyRangeID: $2.KeyRangeID, DestShardID: $4, MetaOnly: true }
	}

opt_redistr_id:
	TASK GROUP any_id {$$ = $3} | /* nothing */ {$$=""}

/* All of this is kinda uggly, refactor to make it more Postgresy */
redistribute_stmt:
	REDISTRIBUTE key_range_select_stmt TO any_id opt_batch_size opt_redistr_id
	{
		$$ = &RedistributeKeyRange{
			KeyRangeID: $2.KeyRangeID,
			DestShardID: $4,
			BatchSize: $5,
			Id: $6,
			Check: true,
			Apply: true,
		}
	} | REDISTRIBUTE key_range_select_stmt TO any_id opt_batch_size opt_redistr_id CHECK {
		$$ = &RedistributeKeyRange{
			KeyRangeID: $2.KeyRangeID,
			DestShardID: $4,
			BatchSize: $5,
			Id: $6,
			Check: true,
		}
	} | REDISTRIBUTE key_range_select_stmt TO any_id opt_batch_size opt_redistr_id APPLY {
		$$ = &RedistributeKeyRange{
			KeyRangeID: $2.KeyRangeID,
			DestShardID: $4,
			BatchSize: $5,
			Id: $6,
			Apply: true,
		}
	} | REDISTRIBUTE key_range_select_stmt TO any_id opt_batch_size opt_redistr_id NOWAIT {
		$$ = &RedistributeKeyRange{
			KeyRangeID: $2.KeyRangeID,
			DestShardID: $4,
			BatchSize: $5,
			Id: $6,
			Check: false, /* or true, doesnt matter */
			Apply: true,
			NoWait: true,
		}
	}

rebalance_stmt:
	REBALANCE distribution_select_stmt opt_custom_distr_range opt_batch_size opt_check
	{
		$$ = &RebalanceDistribution{
			Distribution: $2,
			DataKeyRange: $3,
			Shards: []string{"*"},
			BatchSize: $4,
			DryRun: $5,
		}
	} | REBALANCE distribution_select_stmt opt_custom_distr_range USING ALL SHARDS opt_batch_size opt_check {
		$$ = &RebalanceDistribution{
			Distribution: $2,
			DataKeyRange: $3,
			Shards: []string{"*"},
			BatchSize: $7,
			DryRun: $8,
		}
	} | REBALANCE distribution_select_stmt opt_custom_distr_range USING SHARDS any_id_list opt_batch_size opt_check {
		$$ = &RebalanceDistribution{
			Distribution: $2,
			DataKeyRange: $3,
			Shards: $6,
			BatchSize: $7,
			DryRun: $8,
		}
	}

opt_check:
	CHECK         { $$ = true }
	| /* EMPTY */ { $$ = false }

stop_rebalance_stmt:
	STOP REBALANCE
	{
		$$ = &StopRebalance{}
	}

opt_batch_size: BATCH SIZE any_uint			{ $$ = int($3) }
			| /*EMPTY*/						{ $$ = -1 }

unite_key_range_stmt:
	UNITE key_range_select_stmt WITH any_id
	{
		$$ = &UniteKeyRange{KeyRangeIDL: $2.KeyRangeID, KeyRangeIDR: $4}
	}

listen_stmt:
	LISTEN any_val
	{
		$$ = &Listen{addr: $2}
	}

shutdown_stmt:
	SHUTDOWN
	{
		$$ = &Shutdown{}
	}

invalidate_stmt:
	INVALIDATE CACHE
	{
		$$ = &Invalidate{
			Target: SchemaCacheInvalidateTarget,
		}
	} | INVALIDATE SCHEMA CACHE
	{
		$$ =  &Invalidate{
			Target: SchemaCacheInvalidateTarget,
		}
	} | INVALIDATE BACKENDS
	{
		$$ = &Invalidate{
			Target: BackendConnectionsInvalidateTarget,
		}
	} | INVALIDATE BACKENDS WHERE any_id TEQ SCONST
	{
		if !strings.EqualFold($4, "hostname") || $6 == "" {
			yylex.Error("expected hostname = 'host:port'")
			return 1
		}
		$$ = &Invalidate{
			Target: BackendConnectionsInvalidateTarget,
			Hostname: $6,
		}
	} | INVALIDATE STALE CLIENTS
	{
		$$ = &Invalidate{
			Target: StaleClientsInvalidateTarget,
		}
	}

sync_reference_name:
	qualified_name { $$ = $1 }
	| reserved_keyword { $$ = &rfqn.RelationFQN{RelationName: $1} }

sync_reference_tables_stmt:
	SYNC REFERENCE tables_or_relations ON any_id
	{
		$$ = &SyncReferenceTables {
			ShardID: $5,
		}
	} | SYNC REFERENCE table_or_relation sync_reference_name ON any_id
	{
		$$ = &SyncReferenceTables {
			ShardID: $6,
			RelationSelector: $4,
		}
	}

alter_reference_table_storage_stmt:
	ALTER REFERENCE table_or_relation qualified_name STORAGE TO TOPENBR any_id_list TCLOSEBR
	{
		$$ = &AlterReferenceTableStorage {
			RelationSelector: $4,
			Shards: $8,
		}
	}

// coordinator

register_router_stmt:
	REGISTER ROUTER any_id ADDRESS any_val
	{
		$$ = &RegisterRouter{ID: $3, Addr: $5}
	}

unregister_router_stmt:
	UNREGISTER ROUTER any_id
	{
		$$ = &UnregisterRouter{ID: $3}
	} 
	|
	UNREGISTER ROUTER ALL
    {
        $$ = &UnregisterRouter{ID: `*`}
    }

// move tasks

retry_move_task_group:
	RETRY opt_move TASK GROUP any_id opt_no_wait
	{
		$$ = &RetryMoveTaskGroup{ ID: $5, NoWait: $6 }
	}
	|
	RETRY opt_move TASK GROUP ALL opt_no_wait
	{
		$$ = &RetryMoveTaskGroup{ ID: "*", NoWait: $6 }
	}
	

opt_no_wait:
	NOWAIT {
		$$ = true
	} | /* EMPTY */ {
		$$ = false
	}

opt_immediate:
	IMMEDIATE {
		$$ = true
	} | /* EMPTY */ {
		$$ = false
	}

stop_move_task_group:
	STOP opt_move TASK GROUP any_id opt_immediate
	{
		$$ = &StopMoveTaskGroup{ ID: $5, Immediate: $6 }
	}
	|
	STOP opt_move TASK GROUP ALL opt_immediate
	{
		$$ = &StopMoveTaskGroup{ ID: "*",  Immediate: $6 }
	}

opt_move:
	MOVE {} | /* nothing */ {}


/* Control Points */

opt_duration:
	any_uint SECONDS {
		$$ = time.Duration(time.Duration($1) * time.Second)
	} | /* EMPTY */ {
		$$ = time.Duration(1 * time.Minute)
	}

opt_icp_action:
	SLEEP opt_duration {
		$$ = &ICPointAction{
			Act: "sleep",
			Timeout: $2,
		}
	} | WAIT {
		$$ = &ICPointAction{
			Act: "wait",
		}
	} | PANIC {
		$$ = &ICPointAction{
			Act: "panic",
		}
	} | ERROR {
		$$ = &ICPointAction{
			Act: "error",
		}
	} | /* empty */ {
		$$ = &ICPointAction{
			Act: "panic",
		}
	}

icp_stmt:
	ATTACH CONTROL POINT IDENT opt_icp_action {
		$$ = &InstanceControlPoint {
			Name: string($4),
			Enable: true,
			A:		$5,
		}
	} | 
	DETACH CONTROL POINT IDENT {
		$$ = &InstanceControlPoint {
			Name: string($4),
			Enable: false,
		}
	}

rename_stmt:
	RENAME key_range_select_stmt TO any_id 
	{
		$$ = &Rename {
			Element: $2,
			NewID: $4,
		}
	}

begin_stmt:
	BEGIN
	{
		$$ = &Begin{}
	}

commit_stmt:
	COMMIT
	{
		$$ = &Commit{}
	}

rollback_stmt:
	ROLLBACK
	{
		$$ = &Rollback{}
	}

call_stmt:
	CALL any_id TOPENBR any_id_list TCLOSEBR
	{
		$$ = &Call{
			FuncName: $2,
			Args: $4,
		}
	} | CALL any_id TOPENBR TCLOSEBR {
		$$ = &Call{
			FuncName: $2,
			Args: []string{},
		}
	}

%%
