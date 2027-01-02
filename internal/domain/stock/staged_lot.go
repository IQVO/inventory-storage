package stock

import (
	"cmp"
	"errors"
	"slices"
)

// StagedLot is the part of a staged quantity known to carry one LotDate. The
// staged units no StagedLot covers are undated (ADR 0069).
type StagedLot struct {
	LotDate  LotDate
	Quantity int
}

// errCorruptStagedLot refuses a stored lot that says nothing or holds nothing.
var errCorruptStagedLot = errors.New("corrupt staged lot")

// Lots are the dated parts of the staged quantity, earliest date first, lots
// without a date last. It is a copy.
func (s *StagedStock) Lots() []StagedLot { return slices.Clone(s.lots) }

// ReceiveDated stages n more units of lotDate. The zero LotDate is Receive.
// A refused receipt changes nothing.
func (s *StagedStock) ReceiveDated(n int, lotDate LotDate) error {
	if err := s.Receive(n); err != nil {
		return err
	}
	if !lotDate.IsZero() {
		s.addLot(StagedLot{LotDate: lotDate, Quantity: n})
	}
	return nil
}

// HoldLot is Hold for units known to carry lotDate: that lot gives them first,
// and what it cannot give is taken as Hold takes it.
func (s *StagedStock) HoldLot(n int, lotDate LotDate) (moved, shortfall int, err error) {
	if n < 1 {
		return s.Hold(n)
	}
	if i := s.lotIndex(lotDate); i >= 0 {
		named := min(n, s.lots[i].Quantity)
		s.lots[i].Quantity -= named
		s.quantity -= named
		s.trimLots()
		moved = named
	}
	if moved == n {
		return moved, 0, nil
	}
	rest, shortfall, err := s.Hold(n - moved)
	return moved + rest, shortfall, err
}

func (s *StagedStock) lotIndex(lotDate LotDate) int {
	return slices.IndexFunc(s.lots, func(l StagedLot) bool { return l.LotDate.Equal(lotDate) })
}

func (s *StagedStock) addLot(lot StagedLot) {
	if i := s.lotIndex(lot.LotDate); i >= 0 {
		s.lots[i].Quantity += lot.Quantity
		return
	}
	s.lots = append(s.lots, lot)
	slices.SortFunc(s.lots, func(a, b StagedLot) int {
		return cmp.Or(a.LotDate.CompareDate(b.LotDate), cmp.Compare(a.LotDate.Lot(), b.LotDate.Lot()))
	})
}

// trimLots keeps the lots within the staged quantity, earliest date first: a
// draw that names no lot takes the undated units first, then lots without a
// date, then the latest dates. Empty lots are dropped.
func (s *StagedStock) trimLots() {
	left := s.quantity
	kept := s.lots[:0]
	for _, l := range s.lots {
		l.Quantity = min(l.Quantity, left)
		if l.Quantity < 1 {
			continue
		}
		left -= l.Quantity
		kept = append(kept, l)
	}
	s.lots = kept
}
