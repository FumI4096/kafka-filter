<?php

declare(strict_types=1);

namespace Mimon\KafkaFilter\Policies;

use Illuminate\Foundation\Auth\User as AuthUser;
use Mimon\KafkaFilter\Models\KafkaFilterRule;
use Illuminate\Auth\Access\HandlesAuthorization;

class KafkaFilterRulePolicy
{
    use HandlesAuthorization;
    
    public function viewAny(AuthUser $authUser): bool
    {
        return $authUser->can('ViewAny:KafkaFilterRule');
    }

    public function view(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('View:KafkaFilterRule');
    }

    public function create(AuthUser $authUser): bool
    {
        return $authUser->can('Create:KafkaFilterRule');
    }

    public function update(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('Update:KafkaFilterRule');
    }

    public function delete(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('Delete:KafkaFilterRule');
    }

    public function deleteAny(AuthUser $authUser): bool
    {
        return $authUser->can('DeleteAny:KafkaFilterRule');
    }

    public function restore(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('Restore:KafkaFilterRule');
    }

    public function forceDelete(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('ForceDelete:KafkaFilterRule');
    }

    public function forceDeleteAny(AuthUser $authUser): bool
    {
        return $authUser->can('ForceDeleteAny:KafkaFilterRule');
    }

    public function restoreAny(AuthUser $authUser): bool
    {
        return $authUser->can('RestoreAny:KafkaFilterRule');
    }

    public function replicate(AuthUser $authUser, KafkaFilterRule $kafkaFilterRule): bool
    {
        return $authUser->can('Replicate:KafkaFilterRule');
    }

    public function reorder(AuthUser $authUser): bool
    {
        return $authUser->can('Reorder:KafkaFilterRule');
    }

}