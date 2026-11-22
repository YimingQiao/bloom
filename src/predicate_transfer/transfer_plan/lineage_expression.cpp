#include "predicate_transfer/transfer_plan/lineage_expression.hpp"

#include "duckdb/common/assert.hpp"
#include "duckdb/common/numeric_utils.hpp"
#include "duckdb/common/unordered_map.hpp"

#include <algorithm>
#include <charconv>
#include <functional>
#include <limits>
#include <numeric>

namespace duckdb {

shared_ptr<const LineageExpression> LineageExpression::Relation(idx_t symbol, idx_t arity) {
	auto result = make_shared_ptr<LineageExpression>();
	result->head_.resize(arity);
	std::iota(result->head_.begin(), result->head_.end(), idx_t {0});
	result->atoms_.push_back({symbol, result->head_});
	result->Normalize();
	return result;
}

void LineageExpression::Normalize() {
	// Stable alpha-renaming and syntactic duplicate elimination. Equivalent
	// expressions need not get the same signature; equal signatures are exact.
	std::sort(atoms_.begin(), atoms_.end());
	atoms_.erase(std::unique(atoms_.begin(), atoms_.end()), atoms_.end());
	// Variable IDs are local, densely allocated by Relation and Conjoin.
	vector<idx_t> names;
	idx_t next_name = 0;
	auto rename = [&](idx_t &variable) {
		if (variable >= names.size()) {
			names.resize(variable + 1, DConstants::INVALID_INDEX);
		}
		auto &name = names[variable];
		if (name == DConstants::INVALID_INDEX) {
			name = next_name++;
		}
		variable = name;
	};
	for (auto &variable : head_) {
		rename(variable);
	}
	for (auto &atom : atoms_) {
		for (auto &variable : atom.variables) {
			rename(variable);
		}
	}
	variable_count_ = next_name;
	std::sort(atoms_.begin(), atoms_.end());
	signature_.clear();
	auto append_number = [&](idx_t value) {
		char digits[std::numeric_limits<idx_t>::digits10 + 1];
		auto end = std::to_chars(digits, digits + sizeof(digits), value).ptr;
		signature_.append(digits, end);
	};
	auto append_tuple = [&](const vector<idx_t> &variables) {
		signature_ += '(';
		for (auto variable : variables) {
			append_number(variable);
			signature_ += ',';
		}
		signature_ += ')';
	};
	append_tuple(head_);
	for (auto &atom : atoms_) {
		append_number(atom.symbol);
		append_tuple(atom.variables);
	}
	signature_hash_ = std::hash<string> {}(signature_);
	IndexAtoms();
}

void LineageExpression::IndexAtoms() {
	atom_index_.clear();
	for (idx_t i = 0; i < atoms_.size(); i++) {
		atom_index_[atoms_[i].symbol].push_back(i);
	}
}

bool LineageExpression::HasHomomorphism(const LineageExpression &pattern, const LineageExpression &target,
                                        const vector<idx_t> &target_head, idx_t excluded) {
	if (pattern.head_.size() != target_head.size()) {
		return false;
	}
	const auto &candidates = target.atom_index_;
	for (auto &atom : pattern.atoms_) {
		if (!candidates.count(atom.symbol)) {
			return false;
		}
	}
	vector<idx_t> mapping(pattern.variable_count_, DConstants::INVALID_INDEX);
	for (idx_t i = 0; i < pattern.head_.size(); i++) {
		auto &mapped = mapping[pattern.head_[i]];
		if (mapped != DConstants::INVALID_INDEX && mapped != target_head[i]) {
			return false;
		}
		mapped = target_head[i];
	}
	vector<idx_t> order(pattern.atoms_.size());
	std::iota(order.begin(), order.end(), idx_t {0});
	// Start with the most selective relation symbol. A homomorphism is not
	// injective: multiple occurrences can legitimately map to one target atom.
	std::stable_sort(order.begin(), order.end(), [&](idx_t a, idx_t b) {
		return candidates.at(pattern.atoms_[a].symbol).size() < candidates.at(pattern.atoms_[b].symbol).size();
	});
	// One assignment trail for the entire search avoids allocating for every
	// candidate atom. Head bindings are fixed and never put on the trail.
	vector<idx_t> assigned;
	assigned.reserve(pattern.variable_count_);
	auto search = [&](auto &&self, idx_t depth) -> bool {
		if (depth == order.size()) {
			return true;
		}
		auto &atom = pattern.atoms_[order[depth]];
		for (auto candidate : candidates.at(atom.symbol)) {
			if (candidate == excluded) {
				continue;
			}
			auto &other = target.atoms_[candidate];
			if (atom.variables.size() != other.variables.size()) {
				continue;
			}
			const auto checkpoint = assigned.size();
			bool compatible = true;
			for (idx_t i = 0; i < atom.variables.size(); i++) {
				const auto variable = atom.variables[i];
				if (mapping[variable] == DConstants::INVALID_INDEX) {
					mapping[variable] = other.variables[i];
					assigned.push_back(variable);
				} else if (mapping[variable] != other.variables[i]) {
					compatible = false;
					break;
				}
			}
			if (compatible && self(self, depth + 1)) {
				return true;
			}
			while (assigned.size() > checkpoint) {
				mapping[assigned.back()] = DConstants::INVALID_INDEX;
				assigned.pop_back();
			}
		}
		return false;
	};
	return search(search, 0);
}

bool LineageExpression::Implies(const LineageExpression &premise, const LineageExpression &condition) {
	if (&premise == &condition ||
	    (premise.signature_hash_ == condition.signature_hash_ && premise.signature_ == condition.signature_)) {
		return true;
	}
	return HasHomomorphism(condition, premise, premise.head_);
}

void LineageExpression::Simplify() {
	Normalize();
	bool removed = false;
	// A uniquely occurring relation symbol cannot be inferred from other
	// symbols. Only repeated occurrences need a containment check for removal.
	for (idx_t i = atoms_.size(); i > 0;) {
		--i;
		const auto symbol = atoms_[i].symbol;
		if (atom_index_.at(symbol).size() < 2) {
			continue;
		}
		// Exclude this atom only on the target side of the containment test.
		if (HasHomomorphism(*this, *this, head_, i)) {
			removed = true;
			atoms_.erase(atoms_.begin() + NumericCast<ptrdiff_t>(i));
			IndexAtoms();
		}
	}
	if (removed) {
		Normalize();
	}
}

shared_ptr<const LineageExpression> LineageExpression::Project(const vector<idx_t> &positions) const {
	auto result = make_shared_ptr<LineageExpression>(*this);
	result->head_.clear();
	for (auto position : positions) {
		D_ASSERT(position < head_.size());
		result->head_.push_back(head_[position]);
	}
	// Projection only hides output variables. Containment does not require a
	// minimal body; avoid repeating full CQ minimization for each outgoing key.
	result->Normalize();
	return result;
}

shared_ptr<const LineageExpression> LineageExpression::Conjoin(const shared_ptr<const LineageExpression> &left,
                                                               const shared_ptr<const LineageExpression> &right,
                                                               const vector<idx_t> &left_positions) {
	D_ASSERT(left_positions.size() == right->head_.size());
	// Preserve the old immutable result when the new condition is already true.
	vector<idx_t> projected_head;
	projected_head.reserve(left_positions.size());
	for (auto position : left_positions) {
		D_ASSERT(position < left->head_.size());
		projected_head.push_back(left->head_[position]);
	}
	// A fresh predicate on visible columns adds no variables or equalities,
	// and cannot supply a witness for any existing relation symbol.
	if (right->atoms_.size() == 1 && right->variable_count_ == right->head_.size() &&
	    right->atoms_.front().variables == right->head_ && !left->atom_index_.count(right->atoms_.front().symbol)) {
		auto result = make_shared_ptr<LineageExpression>();
		result->head_ = left->head_;
		result->atoms_ = left->atoms_;
		result->atoms_.push_back({right->atoms_.front().symbol, std::move(projected_head)});
		result->Normalize();
		return result;
	}
	// Test the projected head against the existing body and index directly.
	if (HasHomomorphism(*right, *left, projected_head)) {
		return left;
	}
	auto result = make_shared_ptr<LineageExpression>(*left);
	vector<idx_t> mapping(right->variable_count_, DConstants::INVALID_INDEX);
	vector<idx_t> parent(left->variable_count_);
	std::iota(parent.begin(), parent.end(), idx_t {0});
	auto root = [&](idx_t variable) {
		while (parent[variable] != variable) {
			variable = parent[variable];
		}
		return variable;
	};
	for (idx_t i = 0; i < left_positions.size(); i++) {
		D_ASSERT(left_positions[i] < left->head_.size());
		const auto destination = left->head_[left_positions[i]];
		auto &mapped = mapping[right->head_[i]];
		if (mapped == DConstants::INVALID_INDEX) {
			mapped = destination;
		} else {
			// A repeated output variable imposes equality on destination columns.
			parent[root(destination)] = root(mapped);
		}
	}
	for (auto &variable : result->head_) {
		variable = root(variable);
	}
	for (auto &atom : result->atoms_) {
		for (auto &variable : atom.variables) {
			variable = root(variable);
		}
	}
	idx_t next_variable = left->variable_count_;
	for (auto &variable : mapping) {
		variable = variable == DConstants::INVALID_INDEX ? next_variable++ : root(variable);
	}
	for (auto &atom : right->atoms_) {
		Atom copy {atom.symbol, {}};
		for (auto variable : atom.variables) {
			copy.variables.push_back(mapping[variable]);
		}
		result->atoms_.push_back(std::move(copy));
	}
	// Freshly renamed existential variables keep different projection witnesses
	// separate; e.g. pi_a(S_ab) AND pi_b(S_ab) does not become S_ab.
	result->Simplify();
	return result;
}

} // namespace duckdb
