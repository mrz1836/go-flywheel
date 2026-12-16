package node

import "gorm.io/gorm"

// The node's row struct carries no ORM metadata: the registry's statements name
// their table and columns. Some fixtures in these tests still write and read
// node rows through GORM, so this file gives GORM, in the tests alone, the
// row's table and the defaults the columns would supply for a field a fixture
// leaves empty.

func (nodeRow) TableName() string { return "job_nodes" }

// BeforeCreate fills a node row's runners and kinds, whose columns default to an
// empty array, when a fixture leaves them empty.
func (n *nodeRow) BeforeCreate(*gorm.DB) error {
	if n.Runners == "" {
		n.Runners = "[]"
	}
	if n.Kinds == "" {
		n.Kinds = "[]"
	}
	return nil
}
