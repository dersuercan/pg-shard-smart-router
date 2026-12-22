package parser

import (
	"fmt"
	"strconv"
	"strings"

	pg_query "github.com/pganalyze/pg_query_go/v6"
)

type StmtKind int

const (
	StmtUnknown StmtKind = iota
	StmtRead
	StmtWrite
	StmtTxBegin
	StmtTxCommit
	StmtTxRollback
	StmtSetTenant
	StmtResetTenant
	StmtSystem
)

func (k StmtKind) String() string {
	switch k {
	case StmtRead:
		return "READ"
	case StmtWrite:
		return "WRITE"
	case StmtTxBegin:
		return "TX_BEGIN"
	case StmtTxCommit:
		return "TX_COMMIT"
	case StmtTxRollback:
		return "TX_ROLLBACK"
	case StmtSetTenant:
		return "SET_TENANT"
	case StmtResetTenant:
		return "RESET_TENANT"
	case StmtSystem:
		return "SYSTEM"
	default:
		return "UNKNOWN"
	}
}

type RouteHint int

const (
	HintNone RouteHint = iota
	HintPrimary
	HintReplica
)

type Analysis struct {
	Kind             StmtKind
	Hint             RouteHint
	ShardKey         string
	ShardKeyParamIdx int
	TenantValue      string
}

type Analyzer struct {
	shardKeyCol  string
	sessionParam string
}

func NewAnalyzer(shardKeyCol, sessionParam string) *Analyzer {
	return &Analyzer{
		shardKeyCol:  strings.ToLower(shardKeyCol),
		sessionParam: strings.ToLower(sessionParam),
	}
}

func (a *Analyzer) Analyze(sql string) (*Analysis, error) {
	trimmed := strings.TrimSpace(sql)
	if trimmed == "" || trimmed == ";" {
		return &Analysis{Kind: StmtSystem}, nil
	}

	tree, err := pg_query.Parse(sql)
	if err != nil {
		return nil, fmt.Errorf("parse sql: %w", err)
	}
	if len(tree.Stmts) == 0 || tree.Stmts[0].Stmt == nil {
		return &Analysis{Kind: StmtSystem}, nil
	}

	res := &Analysis{
		Hint: extractRouteHint(sql),
	}
	switch s := tree.Stmts[0].Stmt.GetNode().(type) {
	case *pg_query.Node_SelectStmt:
		sel := s.SelectStmt
		if len(sel.GetFromClause()) == 0 && len(sel.GetValuesLists()) == 0 {
			res.Kind = StmtSystem
			return res, nil
		}
		if len(sel.GetLockingClause()) > 0 {
			res.Kind = StmtWrite
		} else {
			res.Kind = StmtRead
		}
		res.ShardKey, res.ShardKeyParamIdx = a.extractFromExpr(sel.GetWhereClause())

	case *pg_query.Node_InsertStmt:
		res.Kind = StmtWrite
		res.ShardKey, res.ShardKeyParamIdx = a.extractFromInsert(s.InsertStmt)

	case *pg_query.Node_UpdateStmt:
		res.Kind = StmtWrite
		res.ShardKey, res.ShardKeyParamIdx = a.extractFromExpr(s.UpdateStmt.GetWhereClause())
		if res.ShardKey == "" && res.ShardKeyParamIdx == 0 {
			res.ShardKey, res.ShardKeyParamIdx = a.extractFromTargetList(s.UpdateStmt.GetTargetList())
		}

	case *pg_query.Node_DeleteStmt:
		res.Kind = StmtWrite
		res.ShardKey, res.ShardKeyParamIdx = a.extractFromExpr(s.DeleteStmt.GetWhereClause())

	case *pg_query.Node_TransactionStmt:
		switch s.TransactionStmt.GetKind() {
		case pg_query.TransactionStmtKind_TRANS_STMT_BEGIN, pg_query.TransactionStmtKind_TRANS_STMT_START:
			res.Kind = StmtTxBegin
		case pg_query.TransactionStmtKind_TRANS_STMT_COMMIT:
			res.Kind = StmtTxCommit
		case pg_query.TransactionStmtKind_TRANS_STMT_ROLLBACK:
			res.Kind = StmtTxRollback
		default:
			res.Kind = StmtWrite
		}

	case *pg_query.Node_VariableSetStmt:
		vs := s.VariableSetStmt
		if strings.EqualFold(vs.GetName(), a.sessionParam) {
			switch vs.GetKind() {
			case pg_query.VariableSetKind_VAR_SET_VALUE:
				if len(vs.GetArgs()) > 0 {
					val, _ := extractValue(vs.GetArgs()[0])
					res.Kind = StmtSetTenant
					res.TenantValue = val
					return res, nil
				}
			case pg_query.VariableSetKind_VAR_RESET:
				res.Kind = StmtResetTenant
				return res, nil
			}
		}
		res.Kind = StmtSystem

	case *pg_query.Node_VariableShowStmt, *pg_query.Node_DiscardStmt, *pg_query.Node_DeallocateStmt:
		res.Kind = StmtSystem

	default:
		res.Kind = StmtWrite
	}

	return res, nil
}

func (a *Analyzer) extractFromInsert(ins *pg_query.InsertStmt) (string, int) {
	colIdx := -1
	for i, colNode := range ins.GetCols() {
		if rt := colNode.GetResTarget(); rt != nil && strings.EqualFold(rt.GetName(), a.shardKeyCol) {
			colIdx = i
			break
		}
	}
	if colIdx < 0 {
		return "", 0
	}

	sel := ins.GetSelectStmt().GetSelectStmt()
	if sel == nil || len(sel.GetValuesLists()) == 0 {
		return "", 0
	}
	firstRow := sel.GetValuesLists()[0].GetList()
	if firstRow == nil || colIdx >= len(firstRow.GetItems()) {
		return "", 0
	}
	return extractValue(firstRow.GetItems()[colIdx])
}

func (a *Analyzer) extractFromTargetList(targets []*pg_query.Node) (string, int) {
	for _, t := range targets {
		rt := t.GetResTarget()
		if rt != nil && strings.EqualFold(rt.GetName(), a.shardKeyCol) {
			return extractValue(rt.GetVal())
		}
	}
	return "", 0
}

func (a *Analyzer) extractFromExpr(node *pg_query.Node) (string, int) {
	if node == nil {
		return "", 0
	}

	switch n := node.GetNode().(type) {
	case *pg_query.Node_BoolExpr:
		if n.BoolExpr.GetBoolop() == pg_query.BoolExprType_AND_EXPR {
			for _, arg := range n.BoolExpr.GetArgs() {
				if val, idx := a.extractFromExpr(arg); val != "" || idx > 0 {
					return val, idx
				}
			}
		}

	case *pg_query.Node_AExpr:
		expr := n.AExpr
		if expr.GetKind() != pg_query.A_Expr_Kind_AEXPR_OP || !isEqualsOp(expr.GetName()) {
			return "", 0
		}
		if a.matchesShardColumn(expr.GetLexpr()) {
			return extractValue(expr.GetRexpr())
		}
		if a.matchesShardColumn(expr.GetRexpr()) {
			return extractValue(expr.GetLexpr())
		}
	}

	return "", 0
}

func (a *Analyzer) matchesShardColumn(node *pg_query.Node) bool {
	if node == nil {
		return false
	}
	cr := node.GetColumnRef()
	if cr == nil || len(cr.GetFields()) == 0 {
		return false
	}
	last := cr.GetFields()[len(cr.GetFields())-1]
	if s := last.GetString_(); s != nil {
		return strings.EqualFold(s.GetSval(), a.shardKeyCol)
	}
	return false
}

func isEqualsOp(names []*pg_query.Node) bool {
	if len(names) == 0 {
		return false
	}
	last := names[len(names)-1]
	if s := last.GetString_(); s != nil {
		return s.GetSval() == "="
	}
	return false
}

func extractValue(node *pg_query.Node) (string, int) {
	if node == nil {
		return "", 0
	}
	switch n := node.GetNode().(type) {
	case *pg_query.Node_TypeCast:
		return extractValue(n.TypeCast.GetArg())
	case *pg_query.Node_ParamRef:
		return "", int(n.ParamRef.GetNumber())
	case *pg_query.Node_AConst:
		switch v := n.AConst.GetVal().(type) {
		case *pg_query.A_Const_Ival:
			return strconv.FormatInt(int64(v.Ival.GetIval()), 10), 0
		case *pg_query.A_Const_Sval:
			return v.Sval.GetSval(), 0
		case *pg_query.A_Const_Fval:
			return v.Fval.GetFval(), 0
		}
	}
	return "", 0
}

func extractRouteHint(sql string) RouteHint {
	for i := 0; i < len(sql); {
		start := strings.Index(sql[i:], "/*+")
		if start < 0 {
			return HintNone
		}
		start += i + 3
		end := strings.Index(sql[start:], "*/")
		if end < 0 {
			return HintNone
		}
		for _, tok := range strings.Fields(sql[start : start+end]) {
			switch strings.ToLower(tok) {
			case "route:primary":
				return HintPrimary
			case "route:replica":
				return HintReplica
			}
		}
		i = start + end + 2
	}
	return HintNone
}
